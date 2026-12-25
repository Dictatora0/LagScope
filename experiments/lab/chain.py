"""Local-only end-to-end acquisition. Injection requires explicit CLI opt-in."""
import argparse
import json
import os
import subprocess
import sys
import time
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Lock
from uuid import uuid4

from confluent_kafka import Consumer, Producer
from confluent_kafka.admin import NewTopic
from fastapi.testclient import TestClient
from prometheus_client import start_http_server
from tenacity import Retrying, retry, retry_if_exception_type, stop_after_attempt, stop_after_delay, wait_fixed

from lagscope.api import app
from lagscope.telemetry import Point, Scope, Snapshot
from experiments.bench.db import isolated
from experiments.bench.rca import OUT, save
from experiments.lab.inventory import Inventory, PROP, millis
from experiments.lab.native import instruments
from experiments.lab.record import Workload, Observer, LATENCY, DONE, SENT

BOOT = {"bootstrap.servers": "127.0.0.1:39192", "socket.timeout.ms": 3000}
STEP = 2


class Orders(Workload):
    def __init__(self, service, scope):
        super().__init__()
        self.service, self.scope = service, scope
        self.mode = None
        self.messages = []
        self.lock = Lock()
        self.completed = self.committed_count = self.failed = self.commit_errors = 0
        self.handler = self.commit_ms = 0
        self.sent = 0

    def guard(self, fn):
        try:
            fn()
        except Exception as e:
            self.errors.append(repr(e))
            self.stop.set()

    def produce(self):
        producer = Producer({**BOOT, "message.timeout.ms": 4000})
        def ack(error, msg):
            if error:
                raise RuntimeError(str(error))
            SENT.inc()

        while not self.stop.is_set():
            if self.rate:
                with self.service.tracer.start_as_current_span("produce"):
                    headers = {}
                    PROP.inject(headers)
                    producer.produce(self.scope.topic, uuid4().hex, headers=headers,
                                     partition=self.sent % 2, on_delivery=ack)
                    self.sent += 1
            elif not self.flushed.is_set():
                if producer.flush(5):
                    raise RuntimeError("pending producer deliveries")
                self.flushed.set()
            producer.poll(0)
            self.stop.wait(1 / (self.rate or 20))
        if producer.flush(5):
            raise RuntimeError("unacknowledged orders")

    def consume(self):
        client = Consumer({**BOOT, "group.id": self.scope.group, "auto.offset.reset": "earliest",
                           "enable.auto.commit": False, "enable.auto.offset.store": False})
        client.subscribe([self.scope.topic])
        try:
            while not self.stop.is_set():
                msg = client.poll(.15)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(str(msg.error()))
                # Retry the SAME record before polling again. Reservations use order ID.
                for attempt in Retrying(stop=stop_after_attempt(2), wait=wait_fixed(.08), reraise=True):
                    with attempt:
                        try:
                            m = self.service.process(msg, self.mode, attempt.retry_state.attempt_number)
                        except Exception:
                            with self.lock:
                                self.failed += 1
                            raise
                part = next(s for s in m.segments if s.kind == "consumer")
                with self.lock:
                    self.completed += 1
                    self.handler = part.stop - part.start
                    LATENCY.set(self.handler)
                    DONE.inc()
                start = time.monotonic()
                for attempt in Retrying(stop=stop_after_attempt(2), wait=wait_fixed(.08), reraise=True):
                    with attempt:
                        try:
                            result = client.commit(message=msg, asynchronous=False)
                            if any(p.error for p in result):
                                raise RuntimeError("commit rejected")
                        except Exception:
                            with self.lock:
                                self.commit_errors += 1
                            raise
                with self.lock:
                    self.commit_ms = (time.monotonic()-start)*1000
                    self.committed_count += 1
                    m.committed = True
                    m.visible_ms = millis()
                    self.messages.append(m)
        finally:
            client.close()

    @retry(stop=stop_after_delay(18), wait=wait_fixed(.25), reraise=True)
    def ready(self, observer, drained=False):
        if self.errors:
            raise RuntimeError(self.errors)
        n, ends, commits = observer.status()
        assert n == 1 and min(commits) >= 4 and (not drained or ends == commits)
        return n, ends, commits

    def sample(self, observer, target):
        time.sleep(max(0, target - .35 - time.time()))
        if self.errors:
            raise RuntimeError(self.errors)
        n, ends, commits = observer.status()
        with self.lock:
            point = Point(t=target, sampled_ms=millis(), members=n, end=ends, commit=commits, handler=self.handler,
                          completed=self.completed, failed=self.failed, committed_count=self.committed_count,
                          commit_errors=self.commit_errors, commit_ms=self.commit_ms)
        # Prometheus scrapes asynchronously. Keep scrape rates separate from aligned counters.
        for field, metric in (("produced_per_s", "produced"), ("consumed_per_s", "consumed")):
            value = observer.metric(f"rate(lab_{metric}_total[4s])", time.time(), "127.0.0.1:39194")
            setattr(point, field, value)
        point.visible_at = (millis()+999)//1000
        if point.visible_at > target:
            raise TimeoutError("read missed decision grid")
        return point

    def finish(self, obs):
        self.mode = None
        self.rate = 0
        try:
            if not self.flushed.wait(6):
                raise RuntimeError(self.errors or "flush failed")
            return self.ready(obs, drained=True)
        finally:
            self.stop.set()
            for t in self.threads:
                t.join(7)
            if self.errors or any(t.is_alive() for t in self.threads):
                raise RuntimeError(self.errors or "thread did not exit")


def capture(folder, mode, rate):
    key = uuid4().hex[:10]
    scope = Scope(env="lab", group="g"+key, cluster="loopback", topic="orders"+key, service="consumer")
    obs = Observer(scope.topic, scope.group, BOOT)
    obs.admin.create_topics([NewTopic(scope.topic, 2, 1)])[scope.topic].result(15)
    with isolated() as db, ExitStack() as stack:
        service = Inventory(stack, db)
        work = Orders(service, scope)
        work.rate = rate
        api = stack.enter_context(TestClient(app))
        for thread in work.threads:
            thread.start()
        points = []
        job = None
        try:
            work.ready(obs, drained=True)
            start = int(time.time()) + 4
            for i in range(10):
                point = work.sample(obs, start + i*STEP)
                points.append(point)
                if i == 3:
                    # A health prefix cannot satisfy an alert whose anchor follows it.
                    db.record(Snapshot(scope=scope, source="kafka-prometheus", points=points,
                                       decision=point.t, step=STEP))
                    work.mode = mode
                if i == 4:
                    payload = {"alerts": [dict(status="firing", labels=dict(**scope.model_dump(),
                        alertname="OrderEventLag"), startsAt=datetime.fromtimestamp(point.t, timezone.utc).isoformat())]}
                    job = api.post("/alerts", json=payload).raise_for_status().json()[0]["job_id"]
                    assert db.claim("early") is None
                if i in (6,9):
                    with work.lock:
                        messages = [m for m in work.messages if start*1000 <= m.visible_ms <= point.t*1000]
                    snap = Snapshot(scope=scope, source="kafka-prometheus", points=points, messages=messages,
                                    decision=point.t, baseline_end=start+3*STEP, step=STEP)
                    if i == 6:
                        work.mode = None
                    time.sleep(max(0, point.t - time.time()))
                    db.record(snap)
                    if i == 6:
                        save(folder/"snapshot.json", snap.model_dump(mode="json", exclude_none=True))
                        save(folder/"alert.json", payload)
                        # No fixture import. The queued job binds the new observation in its first claim.
                        worker = subprocess.Popen([sys.executable, "-m", "lagscope.worker",
                                                   "--policy", "tree", "--once"])
                        stack.callback(worker.wait, 35)
                    else:
                        save(folder/"release.json", snap.model_dump(mode="json", exclude_none=True))
        finally:
            drained = None
            try:
                drained = work.finish(obs)
            finally:
                with db.connect() as conn:
                    delta = conn.execute("SELECT 100000-qty AS n FROM inventory WHERE sku=1").fetchone()["n"]
                    distinct = conn.execute("SELECT count(*) AS n FROM reservations WHERE sku=1").fetchone()["n"]
                checks = dict(controller=mode, rate=rate, drained=drained, sent=work.sent, reserved=delta,
                              distinct=distinct, completed=work.completed, committed=work.committed_count,
                              failed=work.failed, commit_errors=work.commit_errors)
                save(folder/"recovery.json", checks)
            assert delta == distinct == work.sent == work.completed == work.committed_count
            assert work.sent == sum(drained[1]) == sum(drained[2])
        if worker.wait(35):
            raise RuntimeError("worker failed")
        saved = api.get("/investigations/"+job).raise_for_status().json()
        save(folder/"job.json", saved)
        print(folder.name, mode, checks, saved["state"], flush=True)
        if saved["state"] != "succeeded":
            raise RuntimeError(saved["error"])


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--inject", action="store_true", required=True)
    parser.add_argument("--rounds", type=int, choices=[1,2,3], default=2)
    args = parser.parse_args()
    out = OUT/"captures"
    out.mkdir(parents=True, exist_ok=False)
    print(out, flush=True)
    with TemporaryDirectory(dir=Path(".rca").resolve()) as tmp, instruments(scratch=Path(tmp)), ExitStack() as stack:
        http, thread = start_http_server(39195, addr="127.0.0.1")
        stack.callback(http.server_close)
        stack.callback(http.shutdown)
        for r in range(args.rounds):
            for i, mode in enumerate(("lock", "pool", "independent")):
                folder = out/f"run-{r*3+i:02}"
                try:
                    capture(folder, mode, 6+r%2)
                except Exception as exc:
                    save(folder/"failure.json", dict(controller=mode, error=type(exc).__name__))
                    raise


if __name__ == "__main__":
    main()
