"""End-to-end replay from sanitized telemetry. Never read recovery labels."""
import json
import subprocess
import sys
from uuid import UUID

from fastapi.testclient import TestClient
from tenacity import Retrying, retry_if_result, stop_after_delay, wait_fixed

from lagscope.api import app
from lagscope.telemetry import Snapshot
from lagscope.worker import work
from experiments.bench.db import isolated
from experiments.bench.rca import REFERENCE


def replay(folder, cli=True):
    with isolated() as db, TestClient(app) as client:
        receipt = client.post("/alerts", json=json.loads((folder/"alert.json").read_text())).raise_for_status().json()[0]
        assert db.claim("early") is None
        snapshot = db.record(Snapshot.model_validate_json((folder/"snapshot.json").read_bytes()))
        poll = Retrying(stop=stop_after_delay(6), wait=wait_fixed(.12), retry=retry_if_result(lambda b: not b))
        poll(work, db, "demo", variant="R3C")
        path = "/investigations/" + receipt["job_id"]
        job = client.get(path).raise_for_status().json()
        assert job["state"] == "succeeded" and job["snapshot_id"] == snapshot
        for ref in job["report"]["refs"]:
            client.get(path+"/evidence/"+ref).raise_for_status()
        if cli:
            subprocess.run([sys.executable,"-m","lagscope","show",job["id"],"--summary"],
                           check=True,timeout=40)
        # Release is published later. Verify both explicit restart modes and old read access.
        newer = db.record(Snapshot.model_validate_json((folder/"release.json").read_bytes()))
        for mode, expected in (("replay",snapshot),("latest",newer)):
            key = db.restart(UUID(job["incident_id"]),mode)
            assert work(db,"demo",variant="R3C")
            after = db.job(key)
            assert after["snapshot_id"] == expected and after["state"]=="succeeded"
            print(mode, key, expected[:10], after["report"]["state"],flush=True)
        assert client.get(path).json()["report"] == job["report"]
        return job


if __name__ == "__main__":
    for i in range(3):
        replay(REFERENCE / "captures" / f"run-{i:02}")
