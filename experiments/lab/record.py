"""Fixed private network, no host endpoints. The injector never enters the Agent."""
import json
import math
import os
import signal
import time
from pathlib import Path
from threading import Event, Thread

import requests
from confluent_kafka import Consumer, ConsumerGroupTopicPartitions, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec
from prometheus_client import Counter, Gauge, start_http_server
from tenacity import retry, stop_after_delay, wait_fixed

from lagscope.events import digest
from lagscope.telemetry import Point, Scope, Snapshot

NATIVE = os.getenv("RCA_NATIVE") == "1"
BROKER = "127.0.0.1:39192" if NATIVE else "kafka:9092"
PROM = "127.0.0.1:39194" if NATIVE else "prometheus:9090"
BOOT = {"bootstrap.servers": BROKER, "socket.timeout.ms": 3000}
GROUP = "order-processing"
TOPIC = "order-events"
STEP = 5
DEST = Path(os.environ["RCA_RECORDINGS"]) if NATIVE else Path("/recordings")
SENT = Counter("lab_produced", "Acknowledged records")
DONE = Counter("lab_consumed", "Handled records")
LATENCY = Gauge("lab_handler_ms", "Last per-record processing duration in ms")


class Workload:
    def __init__(self):
        self.rate = 6
        self.delay = .05
        self.stop = Event()
        self.flushed = Event()
        self.errors = []
        self.threads = [Thread(target=self.guard, args=(fn,), daemon=True)
                        for fn in (self.produce, self.consume)]

    def guard(self, fn):
        try:
            fn()
        except Exception as exc:
            self.errors.append(type(exc).__name__)
            self.stop.set()

    def produce(self):
        producer = Producer({**BOOT, "message.timeout.ms": 5000})

        def ack(error, message):
            if error:
                raise RuntimeError("delivery failed")
            SENT.inc()

        i = 0
        while not self.stop.is_set():
            if self.rate:
                producer.produce(TOPIC, b"order", partition=i % 2, on_delivery=ack)
                i += 1
            elif not self.flushed.is_set():
                if producer.flush(5):
                    raise RuntimeError("producer still has unacknowledged messages")
                self.flushed.set()
            producer.poll(0)
            self.stop.wait(1 / (self.rate or 20))
        if producer.flush(5):
            raise RuntimeError("producer stopped with pending messages")

    def drain(self, observer: "Observer"):
        self.delay = .05
        self.flushed.clear()
        self.rate = 0
        if not self.flushed.wait(7):
            raise RuntimeError("producer did not acknowledge pause")
        return observer.ready(drained=True)

    def consume(self):
        consumer = Consumer({**BOOT, "group.id": GROUP, "auto.offset.reset": "earliest",
                             "enable.auto.commit": False})
        consumer.subscribe([TOPIC])
        try:
            while not self.stop.is_set():
                msg = consumer.poll(.3)
                if msg is None:
                    continue
                if msg.error():
                    raise RuntimeError(msg.error())
                start = time.monotonic()
                time.sleep(self.delay)
                LATENCY.set((time.monotonic() - start) * 1000)
                DONE.inc()
                consumer.commit(message=msg, asynchronous=False)
        finally:
            consumer.close()


class Observer:
    def __init__(self, topic=TOPIC, group=GROUP, boot=BOOT):
        self.group = group
        self.admin = AdminClient(boot)
        self.partitions = [TopicPartition(topic, i) for i in range(2)]

    def status(self):
        groups = self.admin.describe_consumer_groups([self.group], request_timeout=3)
        members = len(groups[self.group].result(timeout=4).members)
        committed = self.admin.list_consumer_group_offsets(
            [ConsumerGroupTopicPartitions(self.group, self.partitions)], request_timeout=3
        )[self.group].result(timeout=4).topic_partitions
        commits = [p.offset for p in sorted(committed, key=lambda p: p.partition)]
        latest = self.admin.list_offsets({p: OffsetSpec.latest() for p in self.partitions},
                                         request_timeout=3)
        ends = [latest[p].result(timeout=4).offset for p in self.partitions]
        if len(commits) != 2 or min(commits) < 0:
            raise RuntimeError("offsets not initialized")
        return members, ends, commits

    @staticmethod
    def metric(query: str, t: int, prom: str = PROM) -> float:
        res = requests.get(f"http://{prom}/api/v1/query",
                           params={"query": query, "time": t}, timeout=2)
        res.raise_for_status()
        values = res.json()["data"]["result"]
        if len(values) != 1 or not math.isfinite(value := float(values[0]["value"][1])):
            raise ValueError("missing sample")
        return value

    @retry(stop=stop_after_delay(35), wait=wait_fixed(1), reraise=True)
    def ready(self, drained: bool = False):
        n, ends, commits = self.status()
        if n != 1 or min(commits) < 3 or (drained and ends != commits):
            raise RuntimeError("group not ready or still draining")
        if not drained and self.metric("rate(lab_consumed_total[4s])", int(time.time())) <= 0:
            raise RuntimeError("no Prometheus consumption history")
        return n, ends, commits

    def sample(self, target: int) -> Point:
        time.sleep(max(0, target - time.time()))
        n, ends, commits = self.status()
        if int(time.time()) != target:
            raise RuntimeError("admin sampling missed UTC interval")
        return Point(t=target, members=n, end=ends, commit=commits,
                     handler=self.metric("lab_handler_ms", target),
                     produced_per_s=self.metric("rate(lab_produced_total[4s])", target),
                     consumed_per_s=self.metric("rate(lab_consumed_total[4s])", target))


def capture(observer: Observer, work: Workload, cause: str | None):
    observer.ready()
    origin = int(time.time()) + 1
    series = []
    try:
        for i in range(7):
            point = observer.sample(origin + STEP * i)
            if work.errors:
                raise RuntimeError(work.errors)
            series.append(point)
            if i == 3:
                if cause == "slow":
                    work.delay = .35
                if cause == "surge":
                    work.rate = 32
    finally:
        recovery = work.drain(observer)
    snap = Snapshot(scope=Scope(env="lab", group=GROUP), source="kafka-prometheus",
                    step=STEP, decision=series[-1].t, points=series)
    row = snap.model_dump(mode="json", exclude_none=True)
    truth = dict(key=digest(row), family=cause or "normal", causes=[cause] if cause else [],
                 state="confirmed" if cause else "normal", onset=origin+3*STEP if cause else None)
    return row, truth, recovery


def terminate(signum, frame):
    raise InterruptedError


def main():
    signal.signal(signal.SIGTERM, terminate)
    start_http_server(39195, addr="127.0.0.1") if NATIVE else start_http_server(9101)
    admin = AdminClient(BOOT)
    admin.create_topics([NewTopic(TOPIC, num_partitions=2, replication_factor=1)])[TOPIC].result(15)
    work = Workload()
    observer = Observer()
    for thread in work.threads:
        thread.start()
    try:
        plan = [None, "slow", "surge"] if os.getenv("RCA_INJECT") == "1" else [None]
        with (DEST / "test.jsonl").open("x") as data, (DEST / "test-truth.jsonl").open("x") as labels:
            for cause in plan:
                work.rate = 6
                row, truth, recovery = capture(observer, work, cause)
                print(json.dumps(row), file=data, flush=True)
                print(json.dumps(truth), file=labels, flush=True)
        # Persist the exact observation that passed equality, before traffic resumes.
        (DEST / "recovered.json").write_text(json.dumps({"status": recovery}))
    finally:
        work.stop.set()
        for thread in work.threads:
            thread.join(6)
        if work.errors or any(t.is_alive() for t in work.threads):
            raise RuntimeError("workload shutdown failed", work.errors)


if __name__ == "__main__":
    main()
