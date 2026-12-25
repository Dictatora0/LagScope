"""Observe a real database-clock lease expiry without modifying any timestamps."""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Event

from tenacity import retry, stop_after_delay, wait_fixed

from experiments.bench.db import counts, isolated
from lagscope.demo import EXAMPLES
from lagscope.diagnosis import Report
from lagscope.events import Webhook
from lagscope.store import LostLease, Store
from lagscope.telemetry import Session, Snapshot
from lagscope.worker import work


def run() -> dict:
    with isolated() as db, ThreadPoolExecutor(1) as pool:
        snapshot = Snapshot.model_validate_json((EXAMPLES/"observations.json").read_text())
        db.record(snapshot)
        receipts = db.receive(Webhook.model_validate_json((EXAMPLES/"alerts.json").read_text()))
        job = receipts[0]["job_id"]
        paused, resume = Event(), Event()

        def worker_a():
            short = Store(lease=.75)
            claim = short.claim("A")
            read = Session(snapshot, claim.attempt)
            try:
                short.progress(claim, "paused", [read.query("members", {})])
            finally:
                read.close()
            paused.set()
            if not resume.wait(50):
                raise TimeoutError
            denied = []
            for name, operation in [
                ("heartbeat", lambda: short.heartbeat(claim)),
                ("progress", lambda: short.progress(claim, "late")),
                ("publish", lambda: short.publish(claim, Report(window=snapshot.window), {})),
            ]:
                try:
                    operation()
                except LostLease:
                    denied.append(name)
            return denied

        old = pool.submit(worker_a)
        try:
            assert paused.wait(5)
            assert db.claim("B") is None
            start = time.monotonic()

            @retry(stop=stop_after_delay(5), wait=wait_fixed(.05), reraise=True)
            def await_expiry():
                with db.connect() as conn:
                    expired = conn.execute("SELECT clock_timestamp()>=lease_until AS expired FROM jobs WHERE id=%s",
                                           (job,)).fetchone()["expired"]
                    if not expired:
                        raise TimeoutError

            await_expiry()
            waited = time.monotonic() - start
            assert work(db, "B")
        finally:
            resume.set()
        rejected = old.result()
        assert rejected == ["heartbeat", "progress", "publish"]
        with db.connect() as conn:
            published = conn.execute("""SELECT r.version,a.holder,r.body->>'state' AS conclusion
                FROM reports r JOIN attempts a ON (a.job_id,a.version)=(r.job_id,r.version)
                WHERE r.job_id=%s""", (job,)).fetchall()
        result = db.job(job)
        assert published == [{"version": 2, "holder": "B", "conclusion": "confirmed"}]
        assert result["attempts"][0]["error"] == "lease_expired"
        assert not set(result["report"]["refs"]) & set(result["attempts"][0]["evidence_ids"])
        return dict(rejected=rejected, waited_s=waited, published=published,
                    attempts=result["attempts"], db=counts(db))


if __name__ == "__main__":
    Path(".rca/runs/diagnostics").mkdir(parents=True, exist_ok=True)
    output = run()
    print(json.dumps(output, default=str, indent=2))
    Path(".rca/runs/diagnostics/takeover.json").write_text(json.dumps(output, default=str, indent=2))
