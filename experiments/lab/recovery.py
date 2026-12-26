"""Controlled crash windows. This controller owns all processes and keeps truth separate."""
import argparse
import hashlib
import json
import os
import subprocess
import sys
import time
import traceback
from contextlib import ExitStack, contextmanager
from datetime import datetime, timezone
from pathlib import Path
from threading import Thread
from uuid import uuid4

import requests
from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi.testclient import TestClient
from opentelemetry.sdk.trace import TracerProvider
from tenacity import Retrying, retry_if_result, stop_after_delay, wait_fixed

from experiments.bench.db import isolated
from experiments.bench.rca import OUT, save
from experiments.lab.actors import BASE
from experiments.lab.inventory import PROP, millis
from experiments.lab.native import instruments
from lagscope.api import build
from lagscope.collector import Config, Kafka
from lagscope.worker import work

PHASES = ("before", "between", "after", "batch")
LOADS = (6, 18)


def wait(fn, seconds=16):
    return Retrying(stop=stop_after_delay(seconds), wait=wait_fixed(.08),
                    retry=retry_if_result(lambda value: not value))(fn)


@contextmanager
def child(path, role):
    cmd = (["lagscope.collector", str(path/"collector.json")] if role == "collector"
           else ["experiments.lab.actors",role,str(path)])
    env = {k:os.environ[k] for k in ("LAGSCOPE_DB_DIR","RCA_SCHEMA","HOME","PATH")}
    with (path/(role+".log")).open("xb") as log, (path/(role+".err")).open("xb") as err:
        proc = subprocess.Popen([sys.executable,"-m",*cmd],env=env,stdout=log,stderr=err,
                                stdin=subprocess.PIPE, text=True)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(4)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()
            proc.stdin.close()


def observe_exit(proc):
    code = proc.wait()
    if code < 0:
        with requests.Session() as http:
            http.trust_env = False
            http.post(BASE+"/observe",json={"exit":dict(actor="A",code=code,at_ms=millis())},timeout=2).raise_for_status()


def verified_status(observer, counts, size):
    try:
        row, _ = observer.status()
    except (ValueError, TimeoutError, KafkaException) as exc:
        print("group pending",repr(exc),flush=True)
        return None
    if (row["commit"] == row["end"] == counts and row["state"] == "STABLE"
            and row["members"] == size and all(row["owners"])):
        return row


def latest(db, condition):
    with db.connect() as conn:
        row = conn.execute("SELECT id FROM snapshots ORDER BY decision DESC LIMIT 1").fetchone()
    if row:
        snap = db.snapshot(row["id"])
        if condition(snap):
            return snap


def trial(folder, cluster, phase, rate):
    token = uuid4().hex[:12]
    scope = dict(env="lab",cluster="loopback",group="g"+token,topic="orders"+token,service="consumer")
    cfg = Config(scope=scope, bootstrap="127.0.0.1:39192", cluster_id=cluster, step=1, dense=True,
                 receipts=BASE+"/receipts",prometheus="http://127.0.0.1:39194")
    save(folder/"scope.json",scope)
    save(folder/"collector.json",cfg.model_dump())
    admin = AdminClient({"bootstrap.servers":cfg.bootstrap})
    if admin.describe_cluster(request_timeout=3).result(4).cluster_id != cluster:
        raise RuntimeError("unowned broker")
    admin.create_topics([NewTopic(scope["topic"],2,1)])[scope["topic"]].result(8)
    producer = Producer({"bootstrap.servers":cfg.bootstrap,"linger.ms":0})
    orders, counts = [], [0,0]
    with isolated() as db, ExitStack() as stack, requests.Session() as http:
        http.trust_env = False
        provider = TracerProvider(shutdown_on_exit=False)
        stack.callback(provider.shutdown)
        tracer = provider.get_tracer("lab")

        def send(part, order=None):
            order = order or uuid4().hex
            with tracer.start_as_current_span("produce"):
                headers = {}
                PROP.inject(headers)
                producer.produce(scope["topic"],order,partition=part,headers=headers)
            counts[part] += 1
            orders.append(dict(order=order,partition=part,offset=counts[part]-1))

        def flush(n):
            if producer.flush(5):
                raise TimeoutError("producer delivery")
            http.post(BASE+"/observe",json={"produced":n},timeout=2).raise_for_status()

        stack.enter_context(child(folder,"inventory"))
        wait(lambda:(folder/"endpoint").exists())
        a = stack.enter_context(child(folder,"A"))
        stack.enter_context(child(folder,"B"))
        send(0)
        send(1)
        flush(2)
        wait(lambda: all("assigned" in (folder/(k+".log")).read_text() for k in ("A","B")), 25)
        observer = Kafka(cfg)
        wait(lambda:verified_status(observer, counts, 2), 30)
        stack.enter_context(child(folder,"collector"))
        # Pairs are issued between sample boundaries; the collector itself decides health.
        for _ in range(14):
            time.sleep((.55-time.time()) % 1)
            send(0)
            send(1)
            flush(2)
            if latest(db, lambda s:True):
                break
        else:
            raise TimeoutError("healthy prefix")
        baseline = wait(lambda:verified_status(observer, counts, 2))
        part = baseline["owners"].index("A")
        offset, target = counts[part], uuid4().hex
        save(folder/"gate",dict(order=target,phase=phase,size=1+rate//2))
        alert_time = datetime.now(timezone.utc)
        send(part,target)
        flush(1)
        def offer():
            for n in range(rate):
                send((n+part)%2)
                flush(1)
                time.sleep(1/rate)

        # Keep polling and applying every record. Delay only the final group
        # commit; no records are sent to A while its commit is at the gate.
        if phase == "batch":
            offer()
        wait(lambda:(folder/"paused").exists())
        barrier = millis()
        with db.connect() as conn:
            exists = conn.execute("SELECT result FROM reservations WHERE order_id=%s",(target,)).fetchone()
        status,_ = observer.status()
        if (bool(exists) != (phase != "before") or status["commit"][part] != offset + int(phase=="after")
                or status["owners"][part] != "A" or a.poll() is not None):
            raise RuntimeError("wrong crash boundary")
        save(folder/"boundary.json",dict(barrier=barrier, committed=status["commit"], business=bool(exists),
                                        target=target, partition=part, offset=offset))
        if phase != "batch":
            offer()
        wait(lambda:latest(db, lambda s: s.points[-1].end == counts
             and s.points[-1].sampled_ms >= barrier and s.points[-1].complete
             and s.points[-1].commit[1-part] == counts[1-part]
             and s.points[-1].commit[part] < counts[part]))
        alert = dict(alerts=[dict(labels=dict(**scope,alertname="OrderEventLag"),
                                  status="firing",startsAt=alert_time.isoformat())])
        save(folder/"alert.json",alert)
        client = stack.enter_context(TestClient(build(db,pooled=False)))
        receipt = client.post("/alerts",json=alert).raise_for_status().json()[0]
        start = millis()
        if phase == "batch":
            a.stdin.write("continue\n")
            a.stdin.flush()
        else:
            monitor = Thread(target=observe_exit,args=(a,))
            monitor.start()
            a.kill()
            monitor.join(5)
            if a.returncode != -9:
                raise RuntimeError("consumer kill not confirmed")
        if not work(db,"first",variant="R4"):
            raise RuntimeError("first claim")
        first = db.job(receipt["job_id"])
        recovered = wait(lambda:verified_status(observer,counts,2 if phase=="batch" else 1),24)
        drained = millis()
        wait(lambda:latest(db,lambda s:s.points[-1].commit == counts
                                   and s.points[-1].end == counts and s.points[-1].complete
                                   and s.points[-1].state == "STABLE" and (s.exits or phase=="batch")))
        job_id = db.restart(first["incident_id"])
        if not work(db,"latest",variant="R4"):
            raise RuntimeError("latest claim")
        last = db.job(job_id)
        final = db.snapshot(last["snapshot_id"])
        with db.connect() as conn:
            stock = conn.execute("SELECT * FROM inventory ORDER BY sku").fetchall()
            reserved = conn.execute("SELECT * FROM reservations ORDER BY order_id").fetchall()
            receipts = conn.execute("SELECT * FROM receipts ORDER BY id").fetchall()
            sizes = conn.execute("""SELECT count(*) samples, sum(pg_column_size(payload))::int written_bytes
                                     FROM snapshots""").fetchone()
        def events(name):
            return [json.loads(line) for line in (folder/(name+".log")).read_text().splitlines()]
        deliveries = {k:events(k) for k in ("A","B")}
        truth = dict(phase=phase,rate=rate,orders=orders, deliveries=deliveries,stock=stock,
                     reservations=reserved,receipts=receipts,recovered=recovered, start=start,drained=drained,
                     baseline=baseline,overhead=dict(**sizes,cycles=events("collector")))
        save(folder/"truth.json", truth)
        for name, job in (("early",first),("final",last)):
            if job["state"] != "succeeded":
                raise RuntimeError(str(job["error"]))
            save(folder/(name+".json"),db.snapshot(job["snapshot_id"]).model_dump(mode="json"))
            save(folder/(name+"-report.json"),job["report"])
        print(folder.name,phase,rate,last["report"]["investigation"]["signals"],drained-start,flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--matrix",action="store_true")
    parser.add_argument("--phase",choices=PHASES,default="between")
    parser.add_argument("--rate",type=int,choices=LOADS,default=6)
    args = parser.parse_args()
    if (os.getenv("RCA_INJECT") != "1" or not os.getenv("LAGSCOPE_DB_DIR")
            or "/.rca/pg-rca." not in os.path.realpath(os.environ["LAGSCOPE_DB_DIR"])):
        raise SystemExit("use make lab-recovery RCA_INJECT=1")
    runs = ([(phase, rate) for _ in range(3) for rate in LOADS for phase in PHASES]
            if args.matrix else [(args.phase,args.rate)])
    OUT.mkdir(parents=True,exist_ok=False)
    code = {str(p): hashlib.sha256(p.read_bytes()).hexdigest() for p in map(Path,(
        "lagscope/recovery.py","lagscope/recording.py","lagscope/collector.py","experiments/lab/actors.py",
        "experiments/lab/inventory.py","experiments/lab/recovery.py"))}
    save(OUT/"protocol.json",dict(split="test" if args.matrix else "dev",cases=runs,code=code,
        targets=dict(before=["ownership_change","consumer_crash","redelivery"],
                     between=["ownership_change","consumer_crash","redelivery","business_dedup","processed_uncommitted"],
                     after=["ownership_change","consumer_crash"],batch=["processed_uncommitted"])))
    failures = 0
    with instruments(scratch=OUT,recovery=True) as (root,env,stack):
        for index,(phase,rate) in enumerate(runs):
            folder = OUT/f"trial-{index:02}"
            try:
                trial(folder, (root/"cluster-id").read_text(), phase, rate)
            except Exception:
                failures += 1
                traceback.print_exc()
                save(folder/"failure.json",dict(phase=phase,rate=rate,error=traceback.format_exc()))
    if failures:
        raise SystemExit(f"{failures} failed trials retained in {OUT}")


if __name__ == "__main__":
    main()
