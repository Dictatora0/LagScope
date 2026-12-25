"""Private schemas only. No TRUNCATE or DELETE on the demo database."""
import json
import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager, nullcontext
from math import ceil
from pathlib import Path
from threading import Barrier
from uuid import uuid4

import httpx
import psutil
from fastapi.testclient import TestClient

from lagscope.api import app
from lagscope.demo import EXAMPLES
from lagscope.store import CLAIM, Store

RESULTS = Path(".rca/runs/diagnostics")


@contextmanager
def isolated():
    db = Store()
    name = "rca_" + uuid4().hex
    old = os.getenv("RCA_SCHEMA", "public")
    with db.connect() as conn:
        conn.execute(f"CREATE SCHEMA {name}")
    os.environ["RCA_SCHEMA"] = name
    try:
        db.migrate()
        yield db
    finally:
        os.environ["RCA_SCHEMA"] = old
        with db.connect() as conn:
            conn.execute(f"DROP SCHEMA {name} CASCADE")


def counts(store: Store) -> dict:
    with store.connect() as conn:
        return conn.execute("""SELECT (SELECT coalesce(sum(deliveries),0)::bigint FROM events) deliveries,
            (SELECT count(*) FROM events) events, (SELECT count(*) FROM incidents) incidents,
            (SELECT count(*) FROM jobs) jobs, (SELECT count(*) FROM attempts) executions,
            (SELECT count(*) FROM jobs WHERE state='queued') backlog,
            (SELECT count(*) FROM reports) reports""").fetchone()


def burst(store: Store, unique: bool, n: int = 100, *, http: httpx.Client | None = None) -> dict:
    gate = Barrier(n + 1, timeout=30)
    alert = json.loads((EXAMPLES / "alerts.json").read_text())["alerts"][0]
    with (nullcontext(http) if http is not None else TestClient(app)) as client:
        def request(i: int) -> tuple:
            payload = dict(alert, fingerprint=f"p{i}" if unique else "p0")
            gate.wait()
            start = time.perf_counter()
            try:
                response = client.post("/alerts", json={"alerts": [payload]})
                response.raise_for_status()
                if response.status_code != 202:
                    raise ValueError("unexpected intake status")
                row = response.json()[0]
                return (time.perf_counter() - start) * 1000, row["incident_id"], row["job_id"]
            except Exception as exc:
                return (time.perf_counter() - start) * 1000, None, type(exc).__name__

        with ThreadPoolExecutor(n) as pool:
            futures = [pool.submit(request, i) for i in range(n)]
            begin = time.perf_counter()
            gate.wait()
            rows = [f.result() for f in futures]
            duration = time.perf_counter() - begin
    times = sorted(round(row[0], 3) for row in rows)
    errors = [row[2] for row in rows if row[1] is None]
    accepted = {(row[1], row[2]) for row in rows if row[1]}
    receipt = {}
    if http is not None and len(accepted) == 1:
        incident_id, job_id = next(iter(accepted))
        receipt = dict(incident_id=incident_id, job_id=job_id)
    return dict(unique=unique, duration_s=duration, concurrency=n, requests=n,
                hardware=[platform.machine(), os.cpu_count(), psutil.virtual_memory().total],
                transport=("authenticated loopback HTTP; worker starts after intake" if http is not None
                           else "in-process ASGI; no worker or model"), errors=errors,
                error_rate=len(errors) / n, p50_ms=times[ceil(.5*n)-1], p95_ms=times[ceil(.95*n)-1],
                p99_ms=times[ceil(.99*n)-1], latencies_ms=times,
                response_ids=len(accepted), db=counts(store), **receipt)


def assert_burst(result: dict) -> None:
    assert result["errors"] == [] and result["response_ids"] == 1
    assert result["db"] == dict(deliveries=result["requests"],
                                events=result["requests"] if result["unique"] else 1,
                                incidents=1, jobs=1, executions=0, backlog=1, reports=0)


def plan() -> None:
    with isolated() as store, store.connect() as db:
        db.execute("""WITH ids AS (INSERT INTO incidents(grouping,env,consumer_group,alertname,first_at,last_at)
            SELECT 'k','lab','orders','lag',now(),now() FROM generate_series(1,10000) RETURNING id)
            INSERT INTO jobs(incident_id,generation,state) SELECT id,1,'succeeded' FROM ids""")
        db.execute("UPDATE jobs SET state='queued' WHERE id=(SELECT id FROM jobs LIMIT 1)")
        db.execute("ANALYZE jobs")
        rows = db.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + CLAIM).fetchone()
        (RESULTS / "claim-plan.json").write_text(json.dumps(rows, indent=2))
        # The planner can use either partial index for one active tuple.
        assert any(name in str(rows) for name in ("runnable", "deadlines"))
        db.execute("""UPDATE jobs SET state='queued' WHERE id IN (
                          SELECT id FROM jobs WHERE state='succeeded' LIMIT 999)""")
        db.execute("ANALYZE jobs")
        busy = db.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) " + CLAIM).fetchone()
        (RESULTS / "claim-backlog.json").write_text(json.dumps(busy, indent=2))
        assert "runnable" in str(busy) and "LockRows" in str(busy)


if __name__ == "__main__":
    RESULTS.mkdir(parents=True, exist_ok=True)
    for mode in (False, True):
        with isolated() as store:
            report = burst(store, mode)
            (RESULTS / f"burst-{int(mode)}.json").write_text(json.dumps(report, indent=2))
            print({k: v for k, v in report.items() if k != "latencies_ms"})
            assert_burst(report)
    plan()
