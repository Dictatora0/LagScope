"""Pre-database CPU microbenchmark. No durability, network, worker or queue."""
import json
import os
import platform
import time
from concurrent.futures import ThreadPoolExecutor
from math import ceil
from pathlib import Path
from threading import Barrier

import psutil

from lagscope.demo import EXAMPLES
from lagscope.events import Webhook


def measure(unique: bool, n: int = 100) -> dict:
    gate = Barrier(n+1)
    alert = json.loads((EXAMPLES / "alerts.json").read_text())["alerts"][0]
    payloads = [json.dumps({"alerts": [dict(alert, fingerprint=str(i if unique else 0))]}) for i in range(n)]

    def parse(payload):
        gate.wait(timeout=20)
        start = time.perf_counter_ns()
        a = Webhook.model_validate_json(payload).alerts[0]
        key, group = a.key, a.grouping
        return key, group, (time.perf_counter_ns()-start)/1e6

    with ThreadPoolExecutor(n) as pool:
        items = [pool.submit(parse, payload) for payload in payloads]
        start = time.perf_counter()
        gate.wait(timeout=20)
        rows = [i.result() for i in items]
        duration = time.perf_counter() - start
    times = sorted(r[2] for r in rows)
    assert len({r[0] for r in rows}) == (n if unique else 1) and len({r[1] for r in rows}) == 1
    return dict(scope="validation and key generation only", unique=unique, concurrency=n,
                platform=platform.platform(), cores=os.cpu_count(), memory=psutil.virtual_memory().total,
                duration_s=duration, error_rate=sum(i.exception() is not None for i in items)/n,
                p50_ms=times[ceil(n*.5)-1], p95_ms=times[ceil(n*.95)-1],
                backlog=None, db_ms=None, latencies_ms=times)


if __name__ == "__main__":
    Path(".rca/runs/diagnostics").mkdir(parents=True, exist_ok=True)
    rows = [measure(mode) for mode in [False, True]]
    Path(".rca/runs/diagnostics/parse.json").write_text(json.dumps(rows, indent=2))
    for item in rows:
        print({k: v for k, v in item.items() if k != "latencies_ms"})
