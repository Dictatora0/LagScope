"""Portable, single-envelope replay. This archive has no queue or concurrency semantics."""
import json
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory
from uuid import UUID, uuid4

from fastapi.testclient import TestClient

from lagscope.api import investigation_api
from lagscope.events import Webhook, belongs
from lagscope.telemetry import Evidence, Snapshot
from lagscope.worker import checked_report, run_child


class Archive:
    def __init__(self, folder: Path, snapshot: Snapshot):
        self.folder = folder
        self.snapshot = snapshot

    def receive(self, body: Webhook) -> list[dict]:
        origin = body.alerts[0]
        if not all(a.status == "firing" and a.grouping == origin.grouping
                   and a.scope == self.snapshot.scope
                   and self.snapshot.window[0] <= a.startsAt.timestamp() <= self.snapshot.decision
                   and belongs(a.startsAt, origin.startsAt, origin.startsAt, None) for a in body.alerts):
            raise ValueError("one aligned firing batch per replay")
        events = Counter(a.key for a in body.alerts)
        ids = {"incident_id": str(uuid4()), "job_id": str(uuid4())}
        with (self.folder / "manifest.json").open("x") as out:
            json.dump({**ids, "events": events, "deliveries": len(body.alerts)}, out)
        return [{**ids, "event": a.key} for a in body.alerts]

    def run(self) -> None:
        manifest = json.loads((self.folder / "manifest.json").read_text())
        ident = manifest["job_id"]
        attempt = f"{ident}/1"
        output = run_child(self.snapshot, attempt)
        if "error" in output:
            raise RuntimeError(output["error"])
        evidence = [Evidence.model_validate(e) for e in output["evidence"]]
        report = checked_report(self.snapshot, attempt, output, evidence)
        with (self.folder / f"{ident}.json").open("x") as out:
            json.dump({**manifest, "report": report.model_dump(mode="json"),
                       "stats": output["stats"], "evidence": output["evidence"]}, out)

    def job(self, ident: UUID) -> dict:
        path = self.folder / f"{ident}.json"
        if not path.is_file():
            raise KeyError
        return json.loads(path.read_text())

    def evidence(self, ident: UUID, ref: str) -> dict:
        return {e["id"]: e for e in self.job(ident)["evidence"]}[ref]


def replay(snap: Snapshot, body: dict) -> dict:
    with TemporaryDirectory() as directory:
        archive = Archive(Path(directory), snap)
        with TestClient(investigation_api(archive)) as client:
            receipts = client.post("/alerts", json=body).raise_for_status().json()
            path = "/investigations/" + receipts[0]["job_id"]
            archive.run()
            job = client.get(path).raise_for_status().json()
            for ref in job["report"]["refs"]:
                client.get(f"{path}/evidence/{ref}").raise_for_status()
            return job
