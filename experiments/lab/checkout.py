"""Isolated synchronous checkout path. Only real loopback HTTP and local PostgreSQL."""
import json
from contextlib import ExitStack
from http.server import BaseHTTPRequestHandler, HTTPServer
from threading import Event, Thread

import psycopg
import requests
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace import SpanKind
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from psycopg_pool import ConnectionPool, PoolTimeout

from experiments.bench.compare import OUT
from experiments.bench.db import isolated

SCENARIOS = ("baseline", "row_lock", "slow_statement", "pool_busy", "slow_peer", "recovery")
EXPECTED = ("normal", "lock_wait", "statement_timeout", "pool_timeout", "downstream_timeout", "normal")


def export(span) -> dict:
    return dict(name=span.name, trace=f"{span.context.trace_id:032x}", id=f"{span.context.span_id:016x}",
                parent=f"{span.parent.span_id:016x}" if span.parent else None,
                start=span.start_time, end=span.end_time,
                elapsed_ms=round((span.end_time-span.start_time)/1e6, 3),
                attributes=dict(span.attributes))


def diagnose(spans: list[dict]) -> dict:
    """Follow one parent chain. Never infer an asynchronous cause from timing."""
    result = dict(finding="unverified", async_causality="unverified", refs=[])
    by_name = {s["name"]: s for s in spans}
    if len(by_name) != len(spans) or len({s["trace"] for s in spans}) != 1:
        return result
    names = ["checkout", "inventory.http", "inventory.reserve", "inventory.pool"]
    if "inventory.sql" in by_name:
        names.append("inventory.sql")
    if set(names) != set(by_name) or by_name["checkout"]["parent"] is not None:
        return result
    chain = [by_name[n] for n in names]
    root, client, server, acquire = chain[:4]
    # SQL and pool acquisition are sibling spans under inventory.reserve.
    if any(c["parent"] != p["id"] or not p["start"] <= c["start"] <= p["end"]
           for p, c in [(root, client), (client, server)] + [(server, s) for s in chain[3:]]):
        return result
    if any(s["start"] > s["end"] for s in spans):
        return result
    if any(s["end"] > server["end"] for s in chain[3:]) or client["end"] > root["end"]:
        return result
    if client["attributes"].get("read_timeout") and server["end"] > client["end"]:
        finding = "downstream_timeout"
    elif server["end"] > client["end"]:
        return result
    elif acquire["attributes"].get("pool_timeout") and len(chain) == 4:
        finding = "pool_timeout"
    elif len(chain) == 5 and chain[4]["start"] >= acquire["end"]:
        code = chain[4]["attributes"].get("sqlstate")
        finding = {"55P03": "lock_wait", "57014": "statement_timeout"}.get(code)
        if not finding:
            if code or client["attributes"].get("status") != 200:
                return result
            finding = "normal"
    else:
        return result
    return dict(result, finding=finding, refs=[s["id"] for s in chain])


def request(db, pool, tracer, scenario: str) -> None:
    done = Event()
    propagation = TraceContextTextMapPropagator()

    class Inventory(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            ctx = propagation.extract(dict((k.lower(), v) for k, v in self.headers.items()))
            status = 200
            with tracer.start_as_current_span("inventory.reserve", context=ctx, kind=SpanKind.SERVER):
                with ExitStack() as connections:
                    with tracer.start_as_current_span("inventory.pool") as acquire:
                        try:
                            conn = connections.enter_context(pool.connection(timeout=.08))
                        except PoolTimeout:
                            acquire.set_attribute("pool_timeout", True)
                            status = 503
                    if status == 200:
                        with tracer.start_as_current_span("inventory.sql") as sql:
                            try:
                                conn.execute("SET LOCAL lock_timeout='65ms'")
                                conn.execute("SET LOCAL statement_timeout='300ms'")
                                if scenario == "slow_statement":
                                    conn.execute("SET LOCAL statement_timeout='80ms'")
                                if scenario in ("slow_peer", "slow_statement"):
                                    conn.execute("SELECT pg_sleep(.17)")
                                conn.execute("SELECT qty FROM inventory WHERE sku=1 FOR UPDATE")
                            except psycopg.Error as exc:
                                sql.set_attribute("sqlstate", exc.sqlstate or "unknown")
                                conn.rollback()
                                status = 503
            try:
                self.send_response(status)
                self.end_headers()
            except (ConnectionResetError, BrokenPipeError):
                pass
            finally:
                done.set()

    with ExitStack() as stack:
        if scenario == "row_lock":
            holder = stack.enter_context(db.connect())
            holder.execute("SELECT qty FROM inventory WHERE sku=1 FOR UPDATE")
        if scenario == "pool_busy":
            stack.enter_context(pool.connection())
        http = stack.enter_context(HTTPServer(("127.0.0.1", 0), Inventory))
        http.timeout = 2
        worker = Thread(target=http.handle_request, daemon=True)
        worker.start()
        stack.callback(worker.join, 3)
        client = stack.enter_context(requests.Session())
        client.trust_env = False
        with tracer.start_as_current_span("checkout"):
            with tracer.start_as_current_span("inventory.http", kind=SpanKind.CLIENT) as span:
                headers = {}
                propagation.inject(headers)
                try:
                    resp = client.post(f"http://127.0.0.1:{http.server_port}/reserve", headers=headers,
                                       timeout=(1, .07 if scenario == "slow_peer" else 1),
                                       allow_redirects=False)
                    span.set_attribute("status", resp.status_code)
                except requests.ReadTimeout:
                    span.set_attribute("read_timeout", True)
        if not done.wait(2):
            raise TimeoutError("inventory did not finish")


def experiment(repeats: int = 3) -> list[dict]:
    sink = InMemorySpanExporter()
    provider = TracerProvider(shutdown_on_exit=False)
    provider.add_span_processor(SimpleSpanProcessor(sink))
    tracer = provider.get_tracer("order-lab")
    results = []
    with ExitStack() as stack:
        stack.callback(provider.shutdown)
        db = stack.enter_context(isolated())
        with db.connect() as conn:
            conn.execute("CREATE TABLE inventory(sku int PRIMARY KEY, qty int NOT NULL)")
            conn.execute("INSERT INTO inventory VALUES (1, 5)")
        pool = stack.enter_context(ConnectionPool(kwargs=db._options(), min_size=1, max_size=1,
                                                   open=False, timeout=2))
        pool.wait()
        for repeat in range(repeats):
            for scenario, expected in zip(SCENARIOS, EXPECTED, strict=True):
                sink.clear()
                request(db, pool, tracer, scenario)
                spans = [export(s) for s in sink.get_finished_spans()]
                prediction = diagnose(spans)
                results.append(dict(repeat=repeat, scenario=scenario, spans=spans,
                                    expected=expected, diagnosis=prediction))
            with db.connect() as conn:
                assert conn.execute("SELECT qty FROM inventory WHERE sku=1 FOR UPDATE NOWAIT").fetchone()["qty"] == 5
    return results


if __name__ == "__main__":
    OUT.mkdir(parents=True, exist_ok=True)
    rows = experiment()
    with (OUT / "checkout.jsonl").open("w") as stream:
        for row in rows:
            print(json.dumps(row), file=stream)
            print(row["scenario"], row["diagnosis"]["finding"], row["spans"][-1]["elapsed_ms"])
    assert all(r["expected"] == r["diagnosis"]["finding"] for r in rows)
