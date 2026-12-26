"""Paired queue experiment and real tree subprocess throughput. Private schemas only."""
import json
import socket
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone
from math import ceil
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

import httpx

from experiments.bench.db import isolated
from experiments.bench.http_smoke import await_job
from experiments.bench.rca import OUT, REFERENCE, save
from experiments.bench.rca.load import jobs, launch, until
from lagscope.diagnosis import Report
from lagscope.events import Webhook
from lagscope.store import CLAIM
from lagscope.telemetry import Snapshot

OLD = Path(__file__).with_name("claim_before.sql").read_text()


def percentiles(values):
    data = sorted(values)
    return {f"p{k}":round(data[ceil(len(data)*k/100)-1],3) for k in (50,95,99)}


def compare(rows):
    result = {arm:percentiles(x for r in rows if r["arm"] == arm for x in r["queue"])
              for arm in ("before","after")}
    result["p95_reduction"] = round(1-result["after"]["p95"]/result["before"]["p95"],5)
    return result


def mixed(arm):
    query = OLD if arm=="before" else CLAIM
    with isolated() as db, patch("lagscope.store.CLAIM",query), db.pooled():
        def enqueue(n, pending):
            extra = dict(cluster="local",topic="orders") if pending else {}
            alerts = [dict(status="firing", startsAt=datetime.now(timezone.utc),
                           labels=dict(env="bench",group=f"g{pending}{k}",alertname="OrderEventLag",**extra))
                      for k in range(n)]
            return db.receive(Webhook(alerts=alerts))
        enqueue(8,True)
        ready = enqueue(12,False)
        with db.connect() as conn:
            plan = conn.execute("EXPLAIN (ANALYZE, BUFFERS, FORMAT JSON) "+query).fetchone()["QUERY PLAN"]
        polls, queue, waits = 0, [], []
        for row in ready:
            claim = None
            while claim is None:
                claim = db.claim("single")
                polls += 1
                if not claim:
                    time.sleep(.3)
            assert claim.id == row["job_id"]
            db.publish(claim,Report(window=(0,0),missing=["scheduler control"]),{})
            queue.append(round(db.job(claim.id)["queue_ms"],3))
            with db.connect() as conn:
                waits.append(conn.execute("""SELECT count(*) n FROM pg_locks
                    WHERE NOT granted AND relation IN ('jobs'::regclass,'queue_policy'::regclass)""").fetchone()["n"])
        return dict(arm=arm,polls=polls,queue=queue,wait_samples=waits,plan=plan)


def service(arm, n=24):
    capture = REFERENCE/"captures/run-00"
    template = json.loads((capture/"alert.json").read_text())["alerts"][0]
    snap = Snapshot.model_validate_json((capture/"snapshot.json").read_bytes())
    with isolated() as db, TemporaryDirectory() as home, ExitStack() as stack:
        bodies = []
        for i in range(n):
            snap.scope.group = f"q{i}"
            db.record(snap)
            bodies.append(dict(alerts=[dict(template, labels=dict(template["labels"],group=snap.scope.group))]))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1",0))
            port = sock.getsockname()[1]
        server = launch(stack,["uvicorn","lagscope.server:app","--host","127.0.0.1","--port",str(port)],home)
        http = stack.enter_context(httpx.Client(base_url=f"http://127.0.0.1:{port}/api/incident",
                                   headers={"X-API-Key":Path(home).name},trust_env=False,timeout=12))
        assert await_job(http,"/incidents")==[] and server.poll() is None
        for i in range(2):
            flag = Path(home)/str(i)
            cmd = (["lagscope.worker","--policy","tree"] if arm=="tree"
                   else ["experiments.bench.rca.load","worker",str(flag)])
            proc = launch(stack,cmd,home)
            if arm != "tree":
                until(lambda: flag.exists() and proc.poll() is None)
        time.sleep(.75)
        def post(body):
            start = time.monotonic()
            response = http.post("/alerts",json=body)
            return dict(status=response.status_code,ms=round(1000*(time.monotonic()-start),3))
        with ThreadPoolExecutor(8) as workers:
            start = time.monotonic()
            requests = list(workers.map(post,bodies))
            intake = time.monotonic()-start
        assert all(r["status"]==202 for r in requests)
        until(lambda:sum(r["state"]=="succeeded" for r in jobs(db))==n)
        duration = time.monotonic()-start
        rows = jobs(db)
        with db.connect() as conn:
            leases = conn.execute("SELECT count(*) n FROM attempts WHERE error='lease_expired'").fetchone()["n"]
            duplicates = conn.execute("SELECT count(*)-count(DISTINCT job_id) n FROM reports").fetchone()["n"]
        for row in rows:
            job = db.job(row["id"])
            row["policy"] = job["report"]["version"]
            row["foreign"] = len(set(row["refs"]) - set(job["attempts"][-1]["evidence_ids"]))
            if arm=="tree":
                assert row["policy"]=="r4" and job["report"]["investigation"]["mechanisms"]==["row_lock"]
        return dict(arm=arm,workers=2,clients=8,requests=requests,rows=rows,intake_s=intake,total_s=duration,
                    accepted_per_s=round(n/intake,2),published_per_s=round(n/duration,2),
                    queue_ms=percentiles(r["queue_ms"] for r in rows),leases_expired=leases,
                    retries=sum(r["version"]-1 for r in rows),duplicates=duplicates,
                    foreign=sum(r["foreign"] for r in rows))


def stress():
    print(OUT,flush=True)
    for i, arm in enumerate(("before","after","after","before","before","after")):
        row = mixed(arm)
        save(OUT/f"queue-{i}.json",row)
    summary = compare([json.loads(f.read_text()) for f in OUT.glob("queue-*.json")])
    print(summary,flush=True)
    for arm in ("tree","delayed-A3"):
        row = service(arm)
        save(OUT/(arm+".json"),row)
        summary[arm] = {k:v for k,v in row.items() if k not in ("requests","rows")}
        print(summary[arm],flush=True)
    save(OUT/"summary.json",summary)


if __name__ == "__main__":
    stress()
