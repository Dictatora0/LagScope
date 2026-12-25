"""Exercise the application against archived Kafka observations without reading labels."""
import json
import subprocess
import sys
from pathlib import Path

from fastapi.testclient import TestClient

from lagscope.api import app
from experiments.bench.db import counts, isolated
from lagscope.demo import render, stamp
from lagscope.telemetry import Snapshot

DATA = Path(__file__).parent/"recorded"/"test.jsonl"


def replay_recordings():
    with isolated() as store, TestClient(app) as client:
        jobs = []
        for line in DATA.read_text().splitlines():
            snap = Snapshot.model_validate_json(line)
            key = store.record(snap)
            alert = {"status": "firing", "startsAt": stamp(snap.points[4].t),
                     "labels": {**snap.scope.model_dump(), "alertname": "OrderEventLag"}}
            receipts = client.post("/alerts", json={"alerts": [alert, alert]}).raise_for_status().json()
            subprocess.run([sys.executable, "-m", "lagscope.worker", "--once"], check=True)
            job = client.get("/investigations/" + receipts[0]["job_id"]).raise_for_status().json()
            assert job["snapshot_id"] == key and job["state"] == "succeeded"
            render(job)
            jobs.append(job)
            recovery = dict(alert, status="resolved", endsAt=stamp(snap.decision))
            client.post("/alerts", json={"alerts": [recovery]}).raise_for_status()
        totals = counts(store)
        assert totals["incidents"] == totals["reports"] == totals["executions"] == len(jobs)
        return dict(counts=totals, jobs=jobs)


if __name__ == "__main__":
    Path(".rca/runs/diagnostics").mkdir(parents=True, exist_ok=True)
    Path(".rca/runs/diagnostics/recorded-jobs.json").write_text(
        json.dumps(replay_recordings(), ensure_ascii=False, indent=2))
