"""In-process ASGI + private PostgreSQL. Fixed request count, no Worker."""
import json
import os
import platform
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from math import ceil
from statistics import median
from threading import Barrier, Lock

import psutil
from fastapi.testclient import TestClient

from lagscope.api import build
from experiments.bench.compare import OUT
from experiments.bench.db import counts, isolated
from lagscope.demo import EXAMPLES
from lagscope.store import Store


class Instrumented(Store):
    """Count application execute calls, excluding transaction management."""
    def __init__(self, batch: bool):
        super().__init__()
        self.batch = batch
        self.calls = 0
        self.lock = Lock()

    @contextmanager
    def connect(self):
        with super().connect() as connection:
            trace = Counter()

            class Cursor:
                @staticmethod
                def execute(*args):
                    trace["n"] += 1
                    return connection.execute(*args)

            try:
                yield Cursor()
            finally:
                with self.lock:
                    self.calls += trace["n"]

    def _receive_batch(self, db, alerts):
        if self.batch:
            return super()._receive_batch(db, alerts)
        # Baseline: same transaction, group lock and state machine, one write per item.
        now = self.clock()
        return [self._event(db, a, now, 1) for a in alerts]


def trial(arm: str, workload: str, requests: int = 100, concurrency: int = 8) -> dict:
    if arm not in ("direct", "pool", "pool_batch") or workload not in ("duplicate", "distinct", "spread"):
        raise ValueError("bad experiment")
    batch = {"duplicate": 32, "distinct": 4, "spread": 4}[workload]
    alert = json.loads((EXAMPLES / "alerts.json").read_text())["alerts"][0]
    groups = min(16, requests) if workload == "spread" else 1
    payloads = [{"alerts": [dict(alert, labels=dict(alert["labels"], group=f"orders{i % groups}"),
                                fingerprint="dup" if workload == "duplicate" else f"p{i}-{j}")
                            for j in range(batch)]} for i in range(requests)]
    store = Instrumented(arm == "pool_batch")
    with isolated() as db, TestClient(build(store, pooled=arm != "direct")) as api:
        assert api.get("/readyz").status_code == 200
        store.calls = 0
        barrier = Barrier(concurrency + 1, timeout=10)

        def post(i):
            if i < concurrency:
                barrier.wait()
            start = time.perf_counter()
            response = api.post("/alerts", json=payloads[i])
            elapsed = (time.perf_counter() - start) * 1000
            if response.status_code == 202:
                assert len(response.json()) == batch
            return round(elapsed, 3), response.status_code

        with ThreadPoolExecutor(concurrency) as pool:
            tasks = [pool.submit(post, i) for i in range(requests)]
            start = time.perf_counter()
            barrier.wait()
            results = [t.result() for t in tasks]
            seconds = time.perf_counter() - start
        totals = counts(db)
        pool_stats = store.pool.get_stats() if store.pool else None
    times = sorted(t for t, _ in results)
    errors = sum(status != 202 for _, status in results)
    if not errors:
        assert totals == dict(deliveries=batch * requests, events=1 if workload == "duplicate"
                              else batch * requests, incidents=groups, jobs=groups,
                              executions=0, reports=0, backlog=groups)
    return dict(arm=arm, workload=workload, requests=requests, concurrency=concurrency,
                batch=batch, duration_s=round(seconds, 5), request_s=round(requests / seconds, 2),
                codes=Counter(status for _, status in results), error_rate=errors/requests,
                db=totals, sql_calls=store.calls, pool=pool_stats, latency_ms=times,
                **{f"p{p}_ms": times[ceil(p*requests/100)-1] for p in (50, 95, 99)})


def run():
    OUT.mkdir(parents=True, exist_ok=True)
    rows = []
    summary = {}
    arms = ["direct", "pool", "pool_batch"]
    with (OUT / "ingest.jsonl").open("w") as stream:
        for workload in ("duplicate", "distinct", "spread"):
            for r in range(3):
                for arm in arms[r:] + arms[:r]:
                    row = trial(arm, workload)
                    rows.append(row)
                    print(json.dumps(dict(repeat=r, **row)), file=stream, flush=True)
                    if row["error_rate"]:
                        raise RuntimeError("inspect request errors")
            for arm in arms:
                same = [v for v in rows if v["arm"] == arm and v["workload"] == workload]
                name = workload + "/" + arm
                summary[name] = {k: median(v[k] for v in same)
                                 for k in ("p50_ms", "p95_ms", "p99_ms", "request_s", "sql_calls")}
                print(name, summary[name], flush=True)
    result = dict(transport="ASGI TestClient, PostgreSQL, no worker or model",
                  hardware=[platform.machine(), os.cpu_count(), psutil.virtual_memory().total],
                  requests=sum(r["requests"] for r in rows), duration_s=sum(r["duration_s"] for r in rows),
                  errors=sum(r["requests"] * r["error_rate"] for r in rows), median_of_three=summary)
    (OUT / "ingest.json").write_text(json.dumps(result, indent=2) + "\n")


if __name__ == "__main__":
    run()
