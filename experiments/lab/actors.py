"""Isolated recovery lab processes. Only consumer A can see its barrier."""
import json
import sys
import time
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from uuid import uuid4

import requests
from confluent_kafka import Consumer
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_fixed

from experiments.lab.checkout import export
from experiments.lab.inventory import Inventory, PROP, millis
from lagscope.store import Store

BASE = "http://127.0.0.1:39195"


def span_data(span):
    raw = export(span)
    return dict(kind=span.name, trace=raw["trace"], span=raw["id"], parent=raw["parent"],
                start=raw["start"]//1000000, stop=raw["end"]//1000000,
                result="ok", pid=raw["attributes"].get("pid"))


def inventory(folder, scope):
    db = Store()
    metrics = {name: cls("lagscope_"+name, name, list(scope)).labels(**scope)
               for name,cls in [("handler_ms",Gauge), ("consumed",Counter),
                                ("produced",Counter), ("commit_errors",Counter)]}
    exits, messages, deliveries = [], {}, []
    with ExitStack() as stack:
        inv = Inventory(stack, db)

        class Handler(BaseHTTPRequestHandler):
            def log_message(self,*args):
                pass

            def do_GET(self):
                if self.path == "/metrics":
                    body = generate_latest()
                elif self.path == "/receipts":
                    with db.connect() as conn:
                        conn.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                        rows = conn.execute("SELECT * FROM receipts ORDER BY id").fetchall()
                        for r in rows:
                            r.pop("id")
                        debits = conn.execute("SELECT 200000-sum(qty) n FROM inventory").fetchone()["n"]
                    body = json.dumps(dict(scope=scope, complete=True, receipts=rows, exits=exits,
                                           debits=debits, deliveries=deliveries, messages=list(messages.values())[-160:])).encode()
                else:
                    self.send_error(404)
                    return
                self.send_response(200)
                self.send_header("Content-Type", CONTENT_TYPE_LATEST if self.path == "/metrics" else "application/json")
                self.send_header("Content-Length", str(len(body)))
                self.end_headers()
                self.wfile.write(body)

            def do_POST(self):
                if self.path != "/observe":
                    self.send_error(404)
                    return
                event = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
                if "message" in event:
                    m = event["message"]
                    client = next(s["span"] for s in m["segments"] if s["kind"] == "client")
                    spans = [span_data(s) for s in inv.sink.get_finished_spans()
                             if f"{s.context.trace_id:032x}" == m["trace"]]
                    server = next(s["span"] for s in reversed(spans) if s["parent"] == client)
                    m["segments"].extend(s for s in spans if s["span"] == server or s["parent"] == server)
                    messages[event["request"]] = m
                    metrics["consumed"].inc()
                    metrics["handler_ms"].set(event["duration"])
                elif "committed" in event:
                    for key in event["committed"]:
                        messages[key].update(committed=True, visible_ms=millis())
                elif "poll" in event:
                    deliveries.append(event["poll"])
                elif "exit" in event:
                    exits.append(event["exit"])
                else:
                    for key, n in event.items():
                        metrics[key].inc(n)
                self.send_response(204)
                self.end_headers()

        server = stack.enter_context(HTTPServer(("127.0.0.1",39195), Handler))
        (folder/"endpoint").write_text(inv.url)
        server.serve_forever()


def pause(folder):
    (folder/"paused").write_text(str(millis()))
    if not sys.stdin.readline().strip() == "continue":
        raise RuntimeError("controller disconnected")


@retry(stop=stop_after_attempt(3), wait=wait_fixed(.08),
       retry=retry_if_exception_type((requests.Timeout, requests.ConnectionError)), reraise=True)
def reserve(http, url, headers):
    response = http.post(url, headers=headers, timeout=3, allow_redirects=False)
    if response.status_code != 200:
        raise ValueError(f"reserve HTTP {response.status_code}")
    return response.json()


def consume(folder, scope, actor):
    http = requests.Session()
    http.trust_env = False
    url = (folder/"endpoint").read_text()
    sink = InMemorySpanExporter()
    provider = TracerProvider(shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(sink))
    tracer = provider.get_tracer("orders")
    client = Consumer({"bootstrap.servers":"127.0.0.1:39192", "group.id":scope["group"],
                       "client.id":actor, "session.timeout.ms":3500, "heartbeat.interval.ms":700,
                       "enable.auto.commit":False, "enable.auto.offset.store":False,
                       "auto.offset.reset":"earliest", "partition.assignment.strategy":"range"})
    def observe(**event):
        http.post(BASE+"/observe",json=event,timeout=2).raise_for_status()

    def log(**event):
        print(json.dumps(dict(at=millis(), **event)), flush=True)

    client.subscribe([scope["topic"]], on_assign=lambda c,ps: log(assigned=[p.partition for p in ps]))
    pending = []
    batch = False
    while True:
        msg = client.poll(.2)
        if msg is None:
            continue
        if msg.error():
            raise RuntimeError(str(msg.error()))
        order = msg.value().decode()
        log(order=order, partition=msg.partition(), offset=msg.offset())
        delivery = dict(topic=msg.topic(), partition=msg.partition(), offset=msg.offset())
        identity = dict(**delivery, actor=actor, request=uuid4().hex)
        observe(poll=dict(**identity, order=order, at_ms=millis()))
        gate = {}
        if actor == "A" and (folder/"gate").exists():
            gate = json.loads((folder/"gate").read_text())
        mode = gate.get("phase") if order == gate.get("order") else None
        if mode == "before":
            pause(folder)
        if mode == "batch":
            batch = True
        parent = dict((k,v.decode()) for k,v in msg.headers())
        with tracer.start_as_current_span("consumer", context=PROP.extract(parent), kind=SpanKind.CONSUMER) as root:
            trace = f"{root.get_span_context().trace_id:032x}"
            with tracer.start_as_current_span("client", kind=SpanKind.CLIENT):
                headers = {"Order":order, "Sku":"1", "Delivery":json.dumps(identity)}
                PROP.inject(headers)
                result = reserve(http, url, headers)
                if result != dict(order=order, sku=1, quantity=1):
                    raise ValueError("unexpected reservation")
        spans = [span_data(s) for s in sink.get_finished_spans()]
        sink.clear()
        observe(request=identity["request"], message=dict(**delivery, trace=trace, order=order, delivery=1, segments=spans,
                             witnesses=[], visible_ms=millis(), committed=False,
                             producer=parent["traceparent"].split("-")[2]),
                duration=(root.end_time-root.start_time)/1e6)
        pending.append(identity["request"])
        if batch and len(pending)<gate["size"]:
            continue
        if mode == "between" or batch:
            pause(folder)
        # A failed request or commit must stop the loop before the next poll.
        try:
            ack = client.commit(message=msg, asynchronous=False)
            if not ack or any(p.error for p in ack):
                raise RuntimeError("commit rejected")
        except Exception:
            observe(commit_errors=1)
            raise
        observe(committed=pending)
        pending.clear()
        batch = False
        if mode == "after":
            pause(folder)


if __name__ == "__main__":
    role, path = sys.argv[1:]
    directory = Path(path)
    route = json.loads((directory/"scope.json").read_text())
    if role == "inventory":
        inventory(directory, route)
    else:
        consume(directory, route, role)
