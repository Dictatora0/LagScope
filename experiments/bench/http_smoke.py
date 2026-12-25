"""Check the LagScope server and CLI worker against a private schema on loopback."""
import argparse
import json
import os
import secrets
import signal
import socket
import subprocess
import sys
from contextlib import contextmanager
from tempfile import TemporaryDirectory

import httpx
from tenacity import retry, stop_after_delay, wait_fixed

from experiments.bench.db import RESULTS, assert_burst, burst, counts, isolated
from lagscope.demo import EXAMPLES
from lagscope.telemetry import Snapshot


@contextmanager
def entry(target: str, home: str, token: str, port: int):
    env = dict(PATH=os.environ["PATH"], HOME=home, RCA_SCHEMA=os.environ["RCA_SCHEMA"],
               ENABLE_TELEMETRY="false", ENABLE_CONVERSATION_WORKER="false")
    if target == "api":
        env["LAGSCOPE_API_KEY"] = token
    proc = subprocess.Popen(["make", target, f"PYTHON={sys.executable}", f"INCIDENT_PORT={port}"], env=env, start_new_session=True)
    try:
        yield proc
    finally:
        if proc.poll() is None:
            os.killpg(proc.pid, signal.SIGTERM)
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                # This group belongs exclusively to this test invocation.
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
                raise


@retry(stop=stop_after_delay(30), wait=wait_fixed(.25), reraise=True)
def await_job(client, path):
    result = client.get(path).raise_for_status().json()
    if path != "/incidents" and result["state"] in ("queued", "running", "retry"):
        raise TimeoutError
    return result


def run(*, unique: bool | None = None) -> None:
    with socket.socket() as check:
        check.bind(("127.0.0.1", 0))
        port = check.getsockname()[1]
    token = secrets.token_hex()
    with isolated() as db, TemporaryDirectory() as home, httpx.Client(
        base_url=f"http://127.0.0.1:{port}/api/incident", timeout=15, trust_env=False, headers={"X-API-Key": token}
    ) as client:
        db.record(Snapshot.model_validate_json((EXAMPLES/"observations.json").read_text()))
        with entry("api", home, token, port) as api:
            assert await_job(client, "/incidents") == [] and api.poll() is None
            assert client.get("/incidents", headers={"X-API-Key": ""}).status_code == 401
            if unique is None:
                response = client.post("/alerts", content=(EXAMPLES / "alerts.json").read_bytes(),
                                       headers={"content-type": "application/json"})
                assert response.status_code == 202
                receipt = response.json()[0]
            else:
                receipt = burst(db, unique, http=client)
                target = RESULTS / "integration" / f"http-burst-{int(unique)}.json"
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_text(json.dumps(receipt, indent=2))
                assert_burst(receipt)
            path = "/investigations/" + receipt["job_id"]
            assert client.get(path).json()["state"] == "queued"
            with entry("worker", home, token, port):
                job = await_job(client, path)
                assert job["state"] == "succeeded" and job["report"]["state"] == "confirmed"
                for ref in job["report"]["refs"]:
                    assert client.get(f"{path}/evidence/{ref}").json()["id"] == ref
                assert client.get("/readyz").status_code == 200
                assert "rca_jobs" in client.get("/metrics").text
                assert "OrderEventLag" in client.get("/ui").text
                page = client.get("/ui/incidents/" + receipt["incident_id"]).raise_for_status()
                stats = job["attempts"][-1]["stats"]
                assert "AGENT_INVESTIGATION" in page.text and stats["added_refs"] == 2
                assert "payment" in page.text
                assert f'href="/api/incident/investigations/{job["id"]}/evidence/' in page.text
                print("HTTP 202, queued -> succeeded", counts(db))
                print("UI, readiness, metrics, hybrid", stats["route"], stats["added_refs"])

                if unique is not None:
                    final = counts(db)
                    assert final == dict(receipt["db"], executions=1, reports=1, backlog=0)
                    assert job["id"] == receipt["job_id"] and stats["model"] == "deterministic-v1"
                    receipt.update(after_worker=final, state=job["state"], model=stats["model"],
                                   evidence_refs=job["report"]["refs"], route=stats["route"])
                    target.write_text(json.dumps(receipt, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--bursts", action="store_true", help="Run two 100-client bursts in fresh schemas")
    if parser.parse_args().bursts:
        for unique in (False, True):
            run(unique=unique)
    else:
        run()
