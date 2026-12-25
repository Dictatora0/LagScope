"""The public CLI and HTTP service must agree on the same PostgreSQL history."""
import json
import logging
import subprocess
import sys
from importlib.metadata import version
from pathlib import Path
from unittest.mock import patch

import pytest
import responses
from fastapi.testclient import TestClient
from typer.testing import CliRunner

from experiments.bench.db import counts, isolated
from lagscope.cli import incident_app
from lagscope.demo import EXAMPLES
from lagscope.server import create_app

runner = CliRunner()
fixture = EXAMPLES / "alertmanager.json"
prefix = "/api/incident"


def test_distribution_entrypoint(tmp_path):
    installed = Path(sys.executable).with_name("lagscope")
    for command in ([installed], [sys.executable, "-m", "lagscope"]):
        result = subprocess.run([*command, "--version"], capture_output=True, text=True,
                                cwd=tmp_path, check=True, timeout=15)
        assert result.stdout.strip() == f"LagScope {version('lagscope')}"


@pytest.mark.parametrize("args", [
    [],
    ["--file", str(fixture), "--url", "https://alerts.invalid"],
    ["--file", str(fixture), "--filter", "service=orders"],
    ["--file", str(fixture), "--alertname", "["],
    ["--url", "file:///tmp/private"],
    ["--file", str(fixture), "--limit", "201"],
])
def test_bad_source_is_rejected(args):
    assert runner.invoke(incident_app, ["pull", *args]).exit_code == 2


def test_alertmanager_reads_once_and_deduplicates_with_webhook(tmp_path):
    alert = json.loads(fixture.read_text())[0]
    active = dict(alert, status=dict(state="active", silencedBy=[], inhibitedBy=[]),
                  receivers=[], updatedAt=alert["startsAt"])
    url = "https://alerts.invalid"
    target = tmp_path / "receipt.json"
    with isolated() as db, responses.RequestsMock() as http:
        http.add(responses.GET, url + "/api/v2/alerts", json=[active, active])
        result = runner.invoke(incident_app, ["pull", "--url", url, "--filter", "env=lab",
                               "-n", "1", "--output", str(target)])
        assert result.exit_code == 0, result.output
        assert http.calls[0].request.params["filter"] == "env=lab"
        receipts = json.loads(result.stdout)
        assert json.loads(target.read_text()) == receipts
        assert len(receipts) == 1
        with TestClient(create_app(db, "unit-test-key")) as client:
            assert db.pool is not None
            assert client.get("/healthz").json()["service"] == "LagScope"
            for path in ("/readyz", "/ui", "/metrics", "/openapi.json"):
                assert client.get(prefix + path).status_code == 401
            body = {"alerts": [dict(alert, status="firing")]}
            assert client.post(prefix + "/alerts", json=body).status_code == 401
            assert counts(db)["deliveries"] == 1
            client.headers["Authorization"] = "Bearer unit-test-key"
            response = client.post(prefix + "/alerts", json=body)
            assert response.status_code == 202
            assert response.json()[0]["job_id"] == receipts[0]["job_id"]
            assert counts(db)["deliveries"] == 2
            assert counts(db)["jobs"] == 1
            assert "LagScope" in client.get(prefix + "/ui").text
            assert client.get(prefix + "/openapi.json").json()["info"]["title"].startswith("LagScope")
            assert client.get("/api/chat").status_code == 404
        assert db.pool is None


def test_file_pull_and_worker_use_the_same_store():
    with isolated() as db:
        result = runner.invoke(incident_app, ["import", str(EXAMPLES / "observations.json")])
        assert result.exit_code == 0, result.output
        # A process may already have an upstream handler using stdout.
        with patch.object(logging, "info", side_effect=print):
            result = runner.invoke(incident_app, ["pull", "--file", str(fixture)])
        assert result.exit_code == 0, result.output
        job, = {row["job_id"] for row in json.loads(result.stdout)}
        result = runner.invoke(incident_app, ["worker", "--once"])
        assert result.exit_code == 0, result.output
        with TestClient(create_app(db)) as client:
            report = client.get(prefix + "/investigations/" + job).json()["report"]
            assert report["state"] == "confirmed"
            assert report["facts"]["lag"] == 150


def test_worker_shutdown_does_not_lock_from_signal_handler():
    # Simulate a supervisor signalling the group and forwarding SIGTERM
    # again. A signal handler cannot safely use threading.Event.set.
    script = """
import signal
from threading import Event
from lagscope.worker import run_worker

previous = signal.getsignal(signal.SIGTERM)
class NoWork:
    def claim(self, holder):
        def forbidden(*args):
            raise AssertionError("signal handler acquired an Event lock")
        original = Event.set
        Event.set = forbidden
        try:
            signal.raise_signal(signal.SIGTERM)
            signal.raise_signal(signal.SIGINT)
            signal.raise_signal(signal.SIGTERM)
        finally:
            Event.set = original

run_worker(once=False, policy="tree", store=NoWork())
assert signal.getsignal(signal.SIGTERM) == previous
"""
    subprocess.run([sys.executable, "-c", script], check=True, timeout=8)
