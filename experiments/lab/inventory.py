"""Loopback inventory and observations. The controller alone can hold resources."""
import json
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from uuid import uuid4

import requests
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool
from tenacity import retry, stop_after_delay, wait_fixed

from lagscope.recording import request_digest
from lagscope.telemetry import Message, Segment, Witness
from experiments.lab.checkout import export

PROP = TraceContextTextMapPropagator()


def millis():
    return time.time_ns() // 1_000_000


class Injection:
    """Signal acquisition before starting the request, sample before release."""
    def __init__(self, db, pool, sku, mode):
        self.db, self.pool, self.sku, self.mode = db, pool, sku, mode
        self.ready, self.started = Event(), Event()
        self.observed = None
        self.pid = None

    @retry(stop=stop_after_delay(1), wait=wait_fixed(.006), reraise=True)
    def observe(self, monitor, owner):
        if self.mode == "pool":
            stats = self.pool.get_stats()
            assert stats["requests_waiting"] > 0 and stats["pool_available"] == 0
            return Witness(t=millis(), trace=self.trace, span=self.span,
                           size=stats["pool_size"], busy=stats["pool_size"], queued=stats["requests_waiting"])
        # Only the pid of this SQL operation and this run's own blocking backend.
        monitor.execute("SELECT pg_stat_clear_snapshot()")
        row = monitor.execute("""SELECT wait_event_type, wait_event FROM pg_stat_activity
            WHERE pid=%s AND %s=ANY(pg_blocking_pids(pid)) AND wait_event_type='Lock'
            AND EXISTS(SELECT FROM pg_locks WHERE pid=%s AND relation='inventory'::regclass
                AND mode='RowExclusiveLock' AND granted)""", (self.pid, owner, self.pid)).fetchone()
        assert row
        return Witness(t=millis(), trace=self.trace, span=self.span, pid=self.pid,
                       blocker=owner, wait=row["wait_event_type"], event=row["wait_event"],
                       resource="inventory")

    def hold(self):
        with ExitStack() as stack:
            monitor = stack.enter_context(self.db.connect())
            if self.mode == "pool":
                for _ in range(self.pool.max_size):
                    stack.enter_context(self.pool.connection())
                owner = None
            else:
                lock = stack.enter_context(self.db.connect())
                lock.execute("SELECT qty FROM inventory WHERE sku=%s FOR UPDATE", (self.sku,))
                owner = lock.info.backend_pid
            self.ready.set()
            if not self.started.wait(2):
                raise TimeoutError("no corresponding operation")
            self.observed = self.observe(monitor, owner)
            # Matched dose begins only after positive observation of the wait.
            time.sleep(.29)

    def signal(self, span, pid=None):
        self.trace = f"{span.get_span_context().trace_id:032x}"
        self.span = f"{span.get_span_context().span_id:016x}"
        self.pid = pid
        self.started.set()


class Inventory:
    def __init__(self, stack, db):
        self.db = db
        with db.connect() as conn:
            conn.execute("CREATE TABLE inventory(sku int PRIMARY KEY,qty int)")
            conn.execute("INSERT INTO inventory VALUES (1,100000),(2,100000)")
            conn.execute("""CREATE TABLE reservations(order_id text PRIMARY KEY, sku int NOT NULL,
                         fingerprint text NOT NULL, result jsonb NOT NULL)""")
            conn.execute("""CREATE TABLE receipts(id bigserial PRIMARY KEY, topic text, partition int,
                         "offset" bigint, actor text, request text, trace text, "order" text,
                         sku int, fingerprint text, outcome text NOT NULL, result jsonb, at_ms bigint)""")
        self.sink = InMemorySpanExporter()
        provider = TracerProvider(shutdown_on_exit=False)
        provider.add_span_processor(SimpleSpanProcessor(self.sink))
        stack.callback(provider.shutdown)
        self.tracer = provider.get_tracer("orders")
        self.pool = stack.enter_context(ConnectionPool(kwargs=db._options(), min_size=2, max_size=2,
                                                        open=False, timeout=3))
        self.pool.wait()
        self.tasks = stack.enter_context(ThreadPoolExecutor(3))
        self.client = stack.enter_context(requests.Session())
        self.client.trust_env = False
        self.controllers = {}
        self.decoys = []
        service = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_POST(self):
                try:
                    with service.tracer.start_as_current_span("server", kind=SpanKind.SERVER,
                            context=PROP.extract({k.lower(): v for k, v in self.headers.items()})):
                        result = service.reserve(self.headers["Order"], int(self.headers["Sku"]),
                                                 json.loads(self.headers.get("Delivery", "{}")))
                    self.send_response(200 if result else 409)
                    self.send_header("Content-Type", "application/json")
                    self.end_headers()
                    self.wfile.write(json.dumps(result).encode())
                    return
                except Exception:
                    self.send_response(503)
                self.end_headers()

        http = stack.enter_context(ThreadingHTTPServer(("127.0.0.1", 0), Handler))
        self.url = f"http://127.0.0.1:{http.server_port}/reserve"
        thread = Thread(target=http.serve_forever, daemon=True)
        thread.start()
        stack.callback(thread.join, 3)
        stack.callback(http.shutdown)

    def reserve(self, order, sku, delivery=None):
        controller = self.controllers.get(order)
        with ExitStack() as stack:
            with self.tracer.start_as_current_span("acquire") as span:
                if controller and controller.mode == "pool":
                    controller.signal(span)
                conn = stack.enter_context(self.pool.connection(timeout=2))
            with self.tracer.start_as_current_span("sql") as span:
                pid = conn.info.backend_pid
                span.set_attribute("pid", pid)
                conn.execute("SET LOCAL statement_timeout='2s'")
                if controller and controller.mode == "lock":
                    controller.signal(span, pid)
                key = request_digest(order, sku)
                result = dict(order=order, sku=sku, quantity=1)
                created = conn.execute("""INSERT INTO reservations VALUES (%s,%s,%s,%s)
                    ON CONFLICT DO NOTHING RETURNING order_id""", (order, sku, key, Jsonb(result))).fetchone()
                if created:
                    if not conn.execute("""UPDATE inventory SET qty=qty-1 WHERE sku=%s AND qty>0
                                           RETURNING qty""", (sku,)).fetchone():
                        raise ValueError("unknown sku or insufficient stock")
                    outcome = "applied"
                else:
                    saved = conn.execute("SELECT * FROM reservations WHERE order_id=%s", (order,)).fetchone()
                    result = saved["result"]
                    outcome = "duplicate" if saved["fingerprint"] == key else "conflict"
                meta = delivery or {}
                conn.execute("""INSERT INTO receipts(topic,partition,"offset",actor,request,trace,
                    "order",sku,fingerprint,outcome,result,at_ms)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
                    (meta.get("topic"), meta.get("partition"), meta.get("offset"), meta.get("actor"),
                     meta.get("request", uuid4().hex), f"{span.get_span_context().trace_id:032x}",
                     order, sku, key, outcome, Jsonb(result), millis()))
                return None if outcome == "conflict" else result

    def request(self, order, sku, mode):
        gate = None
        if mode in ("lock", "pool"):
            gate = self.controllers[order] = Injection(self.db, self.pool, sku, mode)
            future = self.tasks.submit(gate.hold)
        try:
            if gate and not gate.ready.wait(3):
                raise TimeoutError("acquisition not signalled")
            with self.tracer.start_as_current_span("client", kind=SpanKind.CLIENT):
                headers = {"Order": order, "Sku": str(sku)}
                PROP.inject(headers)
                self.client.post(self.url, headers=headers, timeout=(1, 4), allow_redirects=False).raise_for_status()
        finally:
            if gate:
                self.controllers.pop(order, None)
                future.result(timeout=4)
        return gate.observed if gate else None

    def process(self, msg, mode, delivery):
        headers = {k: v.decode() for k, v in msg.headers()}
        order = msg.value().decode()
        ctx = PROP.extract(headers)
        # A second real inventory call on a separate trace and SKU. It is never
        # the parent or child of the Kafka handler, even when intervals overlap.
        other = self.tasks.submit(self.request, "x"+order, 2, "lock") if mode == "independent" else None
        with self.tracer.start_as_current_span("consumer", context=ctx, kind=SpanKind.CONSUMER) as root:
            trace = f"{root.get_span_context().trace_id:032x}"
            witness = self.request(order, 1, mode)
            time.sleep(.34 if other else .04)
        if other:
            unrelated = other.result(5)
            self.decoys.append(unrelated)
        parts = []
        for item in self.sink.get_finished_spans():
            if item.name not in {"consumer", "client", "server", "acquire", "sql"}:
                continue
            raw = export(item)
            if raw["trace"] == trace:
                parts.append(Segment(kind=item.name, trace=trace, span=raw["id"], parent=raw["parent"],
                                     start=raw["start"]//1000000, stop=raw["end"]//1000000,
                                     result="ok", pid=raw["attributes"].get("pid")))
        witnesses = [witness] if witness else ([unrelated] if other else [])
        return Message(trace=trace, producer=headers["traceparent"].split("-")[2],
                       topic=msg.topic(), partition=msg.partition(), offset=msg.offset(), order=order,
                       delivery=delivery, segments=parts, witnesses=witnesses,
                       visible_ms=millis(), committed=False)
