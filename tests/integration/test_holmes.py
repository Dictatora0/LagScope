"""Run against the real Holmes CLI, server and executor with LagScope installed."""
import json
import subprocess
import sys
from unittest.mock import Mock
from uuid import UUID

import pytest
import responses
from typer.testing import CliRunner

from holmes.config import Config
from holmes.main import app
from holmes.plugins.sources.prometheus.plugin import AlertManagerSource
from experiments.bench.db import counts, isolated
from lagscope.demo import EXAMPLES

runner = CliRunner()


def command(*args):
    result = runner.invoke(app, list(args))
    assert result.exit_code == 0, (result.output, result.exception)
    return result.stdout


def incoming():
    template = json.loads((EXAMPLES / "alerts.json").read_text())["alerts"][0]
    template["labels"]["severity"] = "warning"
    return dict(template, fingerprint="order0", status="active", endsAt="0001-01-01T00:00:00Z")


def test_existing_alertmanager_command_queues_without_discovery(monkeypatch, tmp_path):
    def forbidden(*args, **kwargs):
        pytest.fail("enqueue must not construct the general agent or discover tools")

    monkeypatch.setattr(Config, "create_toolcalling_llm", forbidden)
    monkeypatch.setattr(Config, "create_tool_executor", forbidden)
    data = tmp_path / "alerts.json"
    alert = incoming()
    data.write_text(json.dumps([alert, alert, dict(alert, fingerprint="order1")]))
    with isolated() as store:
        command("incident", "init")
        command("incident", "import", str(EXAMPLES / "observations.json"))
        output = tmp_path / "receipts.json"
        receipts = json.loads(command("investigate", "alertmanager", "--alertmanager-file", str(data),
                                      "--enqueue", "--json-output-file", str(output)))
        assert receipts == json.loads(output.read_text())
        assert len(receipts) == 3 and len({x["job_id"] for x in receipts}) == 1
        assert counts(store)["jobs"] == 1 and counts(store)["events"] == 2
        job = receipts[0]["job_id"]
        assert store.job(UUID(job))["state"] == "queued"
        subprocess.run([sys.executable, "-m", "holmes.main", "incident", "worker", "--once"],
                       timeout=75, check=True)
        saved = json.loads(command("incident", "show", job))
        assert saved["state"] == "succeeded" and saved["report"]["state"] == "confirmed"
        assert saved["attempts"][0]["stats"]["added_refs"] == 2
        assert saved["report"]["facts"]["lag"] == 150
        assert counts(store)["reports"] == 1
        assert "150" in command("incident", "show", job, "--summary")
        reduced = json.loads(command("investigate", "alertmanager", "--alertmanager-file", str(data),
                                       "--enqueue", "-n", "1"))
        assert len(reduced) == 1 and reduced[0]["job_id"] == job

        incident = receipts[0]["incident_id"]
        replay = json.loads(command("incident", "restart", incident, "--replay"))["job_id"]
        assert replay != job
        assert json.loads(command("incident", "show", replay))["snapshot_id"] == saved["snapshot_id"]
        assert json.loads(command("incident", "cancel", replay))["state"] == "cancelled"
        assert json.loads(command("incident", "show", replay))["state"] == "cancelled"
        # A webhook redelivery keeps its original receipt after a manual restart.
        webhook = tmp_path / "webhook.json"
        webhook.write_text(json.dumps({"alerts": [dict(alert, status="firing")]}))
        assert json.loads(command("incident", "submit", str(webhook)))[0]["job_id"] == job
        row = json.loads(command("incident", "list", "--limit", "1"))[0]
        assert row["id"] == incident and row["investigations"] == 2
        assert row["executions"] == 1 and row["deliveries"] == 5


def test_pull_and_push_converge_and_resolve():
    alert = incoming()
    api = dict(alert, status=dict(state="active", silencedBy=[], inhibitedBy=[]),
               receivers=[], updatedAt=alert["startsAt"])
    with isolated() as store, responses.RequestsMock() as http:
        url = "https://alerts.invalid"
        http.add(responses.GET, url + "/api/v2/alerts", json=[api])
        receipt = json.loads(command("investigate", "alertmanager", "--enqueue", "--alertmanager-url", url))[0]
        with pytest.MonkeyPatch.context() as mp:
            mp.setenv("ENABLE_INCIDENT_API", "true")
            mp.setenv("HOLMES_API_KEY", "test-only")
            # Import the parent app in a clean process, with its normal auth middleware.
            script = """
import json, sys
from fastapi.testclient import TestClient
import server
prefix = '/api/incident'
headers = {'X-API-Key': 'test-only'}
with TestClient(server.app) as c:
    assert c.get('/healthz').status_code == 200
    assert c.get(prefix + '/readyz').status_code == 401
    assert c.get(prefix + '/readyz', headers=headers).status_code == 200
    a = json.load(sys.stdin)
    r = c.post(prefix + '/alerts', headers=headers, json={'alerts':[dict(a,status='firing'),dict(a,status='resolved',endsAt='2025-01-01T00:01:00Z')]})
    assert r.status_code == 202, r.text
    assert r.json()[0]['deliveries'] == 2
    ident = r.json()[0]['incident_id']
    assert c.get(prefix + '/incidents/' + ident, headers=headers).json()['closed_at']
    page = c.get(prefix + '/ui', headers=headers).text
    assert 'href="/api/incident/ui/incidents/' + ident in page, page[:250]
    assert c.get(prefix + '/ui/incidents/' + ident, headers=headers).status_code == 200
    assert c.get(prefix + '/metrics', headers=headers).status_code == 200
    assert server.incident_api.state.store.pool is not None
assert server.incident_api.state.store.pool is None
"""
            subprocess.run([sys.executable, "-c", script], input=json.dumps(alert), text=True,
                           check=True, timeout=80)
        assert counts(store)["events"] == 2 and counts(store)["jobs"] == 1
        assert store.job(UUID(receipt["job_id"]))["state"] == "queued"


def test_default_source_and_issue_metadata_unchanged(tmp_path):
    path = tmp_path / "original.json"
    path.write_text(json.dumps([dict(incoming(), status="firing")]))
    source = AlertManagerSource(url=None, filepath=path)
    issue = source.fetch_issues()[0]
    assert issue.id == source.fetch_alerts()[0].unique_id
    assert issue.raw["fingerprint"] == "order0"
    assert "warning" in issue.presentation_key_metadata


def test_invalid_batch_has_no_partial_side_effects_or_secret_echo(tmp_path):
    data = tmp_path / "invalid.json"
    invalid = dict(incoming(), labels={"alertname": "missing-group"}, annotations={"summary": "private-fixture"})
    data.write_text(json.dumps([incoming(), invalid]))
    with isolated() as store:
        result = runner.invoke(app, ["investigate", "alertmanager", "--alertmanager-file", str(data), "--enqueue"])
        assert result.exit_code != 0 and "private-fixture" not in result.output
        assert "group" in result.output
        assert counts(store)["events"] == 0


def test_default_command_still_investigates_synchronously(monkeypatch, tmp_path):
    path = tmp_path / "original.json"
    path.write_text(json.dumps([dict(incoming(), status="firing")]))
    agent = object()
    investigate = Mock()
    present = Mock()
    enqueue = Mock(side_effect=AssertionError("queue requires explicit opt-in"))
    monkeypatch.setattr(Config, "create_toolcalling_llm", lambda self, **kwargs: agent)
    monkeypatch.setattr("holmes.main._investigate_issue", investigate)
    monkeypatch.setattr("holmes.main.handle_result", present)
    monkeypatch.setattr("holmes.main.enqueue_alertmanager", enqueue)
    command("investigate", "alertmanager", "--alertmanager-file", str(path))
    investigate.assert_called_once()
    assert investigate.call_args.args[0] is agent
    assert investigate.call_args.args[1].raw["fingerprint"] == "order0"
    present.assert_called_once()
    enqueue.assert_not_called()


def test_original_install_does_not_require_postgres_driver(monkeypatch):
    monkeypatch.delenv("ENABLE_INCIDENT_API", raising=False)
    script = '''
import sys
sys.modules["psycopg"] = sys.modules["psycopg_pool"] = None
from fastapi.testclient import TestClient
from typer.testing import CliRunner
import server
from holmes.main import app
with TestClient(server.app) as client:
    assert client.get("/healthz").status_code == 200
    assert client.get("/api/incident/readyz").status_code == 404
runner = CliRunner()
assert runner.invoke(app, ["investigate", "alertmanager", "--help"]).exit_code == 0
result = runner.invoke(app, ["incident", "init"])
assert result.exit_code != 0 and "LagScope requires psycopg" in result.output, result.output
'''
    subprocess.run([sys.executable, "-c", script], check=True, timeout=80)
