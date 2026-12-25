"""Acceptance suite. Requires a running project PostgreSQL. Never silently skipped."""
import json
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from datetime import timedelta
from itertools import permutations
from threading import Barrier, Event

import psycopg
import psutil
import pytest
from fastapi.testclient import TestClient

from lagscope.api import app, build
from experiments.bench import ingest
from experiments.bench.db import assert_burst, burst, counts, isolated
from lagscope.demo import EXAMPLES, demo
from lagscope.diagnosis import Report
from lagscope.events import WINDOW, Webhook
from experiments.lab import checkout
from lagscope.store import LostLease
from lagscope.telemetry import Session, Snapshot
from lagscope.worker import serve, work


@pytest.fixture
def db():
    with isolated() as store:
        yield store


def body(**changes):
    template = json.loads((EXAMPLES / "alerts.json").read_text())["alerts"][0]
    return Webhook(alerts=[dict(template, **changes)])


def submit(db):
    return db.receive(body())[0]["job_id"]


def expire(db, claim):
    # Reproduce clock passage without modifying the host clock.
    with db.connect() as conn:
        conn.execute("""UPDATE jobs SET due=now()-interval '1 second',
            lease_until=now()-interval '1 second' WHERE id=%s""", (claim.id,))


def empty():
    return Report(window=(0, 0), missing=["no metrics"])


def test_api_to_worker(db):
    job = demo(True)
    assert job["report"]["state"] == "confirmed" and job["version"] == 1
    assert counts(db)["reports"] == 1
    with TestClient(app) as client:
        incident = client.get("/incidents").json()[0]
        assert (incident["deliveries"], incident["events"], incident["executions"]) == (3, 2, 1)
        path = "/incidents/" + incident["id"] + "/investigations"
        assert client.post(path).status_code == 202
        assert client.post(path).status_code == 409


@pytest.mark.parametrize("unique", [True, False])
def test_concurrent_webhooks(db, unique):
    assert_burst(burst(db, unique))
    other = body()
    other.alerts[0].labels.env = "canary"
    db.receive(other)
    assert counts(db)["incidents"] == 2


def test_recovery_before_firing_and_next_cycle(db):
    t = body().alerts[0].startsAt
    db.clock = lambda: t + WINDOW
    recovered = db.receive(body(status="resolved", endsAt=t + timedelta(seconds=20)))[0]
    assert submit(db) == recovered["job_id"]
    assert db.claim("A") is None and counts(db)["events"] == 2
    nxt = db.receive(body(startsAt=t + timedelta(seconds=21)))[0]
    assert recovered["incident_id"] != nxt["incident_id"]
    assert counts(db)["jobs"] == 2


def test_sliding_edge_late_and_reminder(db):
    t = body().alerts[0].startsAt
    db.clock = lambda: t
    job = submit(db)
    for when in (t - WINDOW, t + WINDOW):
        assert db.receive(body(startsAt=when))[0]["job_id"] == job
    db.clock = lambda: t + 4 * WINDOW
    assert submit(db) == job
    assert db.receive(body(startsAt=db.clock()))[0]["job_id"] == job
    db.clock = lambda: t + 5 * WINDOW + timedelta(seconds=1)
    assert db.receive(body(startsAt=db.clock()))[0]["job_id"] != job


def test_batch_rollback(db):
    webhook = body()
    webhook.alerts.append(body(startsAt=db.clock() + 3 * WINDOW).alerts[0])
    with pytest.raises(ValueError):
        db.receive(webhook)
    assert counts(db)["events"] == counts(db)["jobs"] == 0


def test_competition_and_skip_locked(db):
    job = submit(db)
    barrier = Barrier(2)

    def compete(owner):
        barrier.wait()
        return db.claim(owner)

    with ThreadPoolExecutor(2) as pool:
        assert sum(bool(x) for x in pool.map(compete, ["X", "Y"])) == 1
    assert counts(db)["executions"] == 1
    a = body()
    a.alerts[0].labels.env = "x"
    locked = db.receive(a)[0]["job_id"]
    a.alerts[0].labels.env = "y"
    other = db.receive(a)[0]["job_id"]
    with db.connect() as conn:
        conn.execute("SELECT 1 FROM jobs WHERE id=%s FOR UPDATE", (locked,))
        assert db.claim("C").id == other
    assert db.job(job)["state"] == "running"


def test_stale_owner_fenced(db):
    job = submit(db)
    resumed = Event()
    a = db.claim("A")
    snap = Snapshot.model_validate_json((EXAMPLES / "observations.json").read_text())
    s = Session(snap, a.attempt)
    db.progress(a, "partial", [s.query("members", {})])
    s.close()

    def stale():
        assert resumed.wait(10)
        with pytest.raises(LostLease):
            db.heartbeat(a)
        with pytest.raises(LostLease):
            db.progress(a, "stale")
        with pytest.raises(LostLease):
            db.publish(a, empty(), {})

    with ThreadPoolExecutor(1) as pool:
        f = pool.submit(stale)
        expire(db, a)
        with pytest.raises(LostLease):
            db.heartbeat(a)
        b = db.claim("B")
        assert b.version == 2
        with pytest.raises(ValueError):
            db.publish(b, Report(window=(0, 0), refs=[s.trace[0].id]), {})
        db.publish(b, empty(), {})
        resumed.set()
        f.result()
    assert counts(db)["reports"] == 1
    assert db.job(job)["attempts"][1]["holder"] == "B"
    with db.connect() as conn:
        assert conn.execute("SELECT version FROM reports").fetchone()["version"] == b.version


def test_real_process_exit(db):
    db.record(Snapshot.model_validate_json((EXAMPLES / "observations.json").read_text()))
    job = submit(db)
    proc = subprocess.Popen([sys.executable, "-m", "lagscope.worker", "--once"])
    try:
        until = time.monotonic() + 10
        while time.monotonic() < until:
            current = db.job(job)
            if current["attempts"] and current["attempts"][0]["progress"] == "investigating":
                break
            time.sleep(.01)
        else:
            pytest.fail("worker did not reach inference")
    finally:
        proc.kill()
        proc.wait()
    assert proc.returncode < 0
    with db.connect() as conn:
        conn.execute("UPDATE jobs SET due=now(),lease_until=now() WHERE id=%s", (job,))
    subprocess.run([sys.executable, "-m", "lagscope.worker", "--once"], check=True)
    assert db.job(job)["state"] == "succeeded" and db.job(job)["version"] == 2
    assert counts(db)["reports"] == 1


def test_cancel_race(db):
    job = submit(db)
    a = db.claim("A")
    gate = Barrier(2)

    def finish():
        gate.wait()
        try:
            db.publish(a, empty(), {})
            return True
        except LostLease:
            return False

    with ThreadPoolExecutor(1) as pool:
        f = pool.submit(finish)
        gate.wait()
        cancelled = db.cancel(job)
        assert f.result() != cancelled
    assert counts(db)["reports"] == int(not cancelled)
    assert db.job(job)["state"] == ("cancelled" if cancelled else "succeeded")
    with pytest.raises(LostLease):
        db.publish(a, empty(), {})


def test_last_expired_and_errors(db):
    job = submit(db)
    for version in range(1, 4):
        a = db.claim("A")
        assert a.version == version
        if version == 1:
            db.fail(a, "rate_limit")
            assert db.job(job)["state"] == "retry"
        expire(db, a)
    assert db.claim("B") is None and db.job(job)["error"] == "attempt_limit"
    assert counts(db)["executions"] == 3 and counts(db)["reports"] == 0


@pytest.mark.parametrize("error", ["invalid", "permission", "quota"])
def test_permanent(db, error):
    job = submit(db)
    db.fail(db.claim("A"), error)
    assert db.job(job)["state"] == "failed" and db.claim("B") is None


def test_deadline_wins_even_with_lease(db):
    job = submit(db)
    claim = db.claim("holder")
    db.heartbeat(claim)
    with db.connect() as conn:
        conn.execute("UPDATE jobs SET deadline=now() WHERE id=%s", (job,))
    with pytest.raises(LostLease):
        db.publish(claim, empty(), {})
    assert db.claim("next") is None
    assert db.job(job)["error"] == "deadline" and counts(db)["reports"] == 0


def test_one_partition_recovered_does_not_close_group(db):
    t = body().alerts[0].startsAt
    a = body(fingerprint="one")
    receipt = db.receive(a)[0]
    db.receive(body(fingerprint="two"))
    db.receive(body(fingerprint="one", status="resolved", endsAt=t+timedelta(seconds=1)))
    assert db.incidents(0, 1)[0]["closed_at"] is None
    db.receive(body(fingerprint="two", status="resolved", endsAt=t+timedelta(seconds=2)))
    assert db.incidents(0, 1)[0]["closed_at"] == t + timedelta(seconds=2)
    assert db.job(receipt["job_id"])["state"] == "queued"
    assert counts(db)["events"] == 4


def test_missing_snapshot_and_explicit_restart(db):
    job = submit(db)
    subprocess.run([sys.executable, "-m", "lagscope.worker", "--once"], check=True)
    original = db.job(job)
    assert original["state"] == "succeeded" and original["report"]["state"] == "insufficient"
    db.record(Snapshot.model_validate_json((EXAMPLES / "observations.json").read_text()))
    next_job = db.restart(original["incident_id"])
    assert db.job(next_job)["generation"] == 2 and db.job(next_job)["snapshot_id"]
    assert db.job(job)["snapshot_id"] is None


def test_cancel_before_result_and_no_double_release(db):
    job = submit(db)
    claim = db.claim("A")
    assert db.cancel(job)
    assert not db.cancel(job)
    with pytest.raises(LostLease):
        db.fail(claim, "timeout")
    assert db.claim("B") is None
    assert db.job(job)["attempts"][0]["error"] == "cancelled"


def test_delayed_retry_not_eligible(db):
    job = submit(db)
    claim = db.claim("A")
    db.fail(claim, "rate_limit")
    with db.connect() as conn:
        due = conn.execute("SELECT due,created_at FROM jobs WHERE id=%s", (job,)).fetchone()
        assert due["due"] > due["created_at"]
        conn.execute("UPDATE jobs SET due=now()+interval '1 minute' WHERE id=%s", (job,))
    assert db.claim("B") is None
    with db.connect() as conn:
        conn.execute("UPDATE jobs SET due=now() WHERE id=%s", (job,))
    b = db.claim("B")
    assert b.version == 2 and db.job(job)["retries"] == 1
    db.publish(b, empty(), {})
    assert counts(db)["reports"] == 1


def test_failed_attempt_keeps_partial_usage_and_evidence(db, monkeypatch):
    snap = Snapshot.model_validate_json((EXAMPLES / "observations.json").read_text())
    db.record(snap)
    job = submit(db)

    def interrupt(snapshot, attempt, heartbeat, **kwargs):
        session = Session(snapshot, attempt)
        try:
            proof = session.query("members", {})
            return {"error": "timeout", "evidence": [proof.model_dump(mode="json")],
                    "stats": {"tool_calls": 1, "input_tokens": None}}
        finally:
            session.close()

    monkeypatch.setattr("lagscope.worker.run_child", interrupt)
    assert work(db, "A")
    failed = db.job(job)
    assert failed["state"] == "retry" and failed["report"] is None
    previous = failed["attempts"][0]
    assert previous["stats"] == {"tool_calls": 1, "input_tokens": None}
    assert len(previous["evidence_ids"]) == 1 and previous["error"] == "timeout"
    with db.connect() as conn:
        conn.execute("UPDATE jobs SET due=now() WHERE id=%s", (job,))
    b = db.claim("B")
    assert b.version == 2 and db.job(job)["evidence"] == []
    ref = previous["evidence_ids"][0]
    assert db.evidence(job, ref)["attempt"] == f"{job}/1"
    with pytest.raises(ValueError, match="foreign evidence"):
        db.publish(b, empty().model_copy(update={"refs": [ref]}), {})
    db.publish(b, empty(), {})
    assert counts(db)["reports"] == 1


@pytest.mark.parametrize("order", list(permutations(range(3))))
@pytest.mark.parametrize("batched", [True, False])
def test_open_cycle_converges(db, order, batched):
    t = body().alerts[0].startsAt
    db.clock = lambda: t + timedelta(seconds=30)
    data = [body(fingerprint="a"), body(fingerprint="a", status="resolved",
            endsAt=t + timedelta(seconds=20)), body(fingerprint="b", startsAt=t+timedelta(seconds=5))]
    if batched:
        receipts = db.receive(Webhook(alerts=[data[i].alerts[0] for i in order]))
    else:
        receipts = [db.receive(data[i])[0] for i in order]
    assert len({r["incident_id"] for r in receipts}) == 1
    assert db.incidents(0, 1)[0]["closed_at"] is None
    for i, r in zip(order, receipts):
        assert db.receive(data[i])[0]["job_id"] == r["job_id"]
    b = receipts[order.index(2)]
    assert db.job(b["job_id"])["state"] == "queued"
    claim = db.claim("first")
    assert claim.id == b["job_id"] and db.claim("other") is None
    assert counts(db)["events"] == 3 and counts(db)["deliveries"] == 6


def test_reopen_preserves_user_cancellation(db):
    t = body().alerts[0].startsAt
    receipt = db.receive(body(fingerprint="a"))[0]
    db.cancel(receipt["job_id"])
    db.receive(body(fingerprint="a", status="resolved", endsAt=t+timedelta(seconds=10)))
    db.receive(body(fingerprint="b", startsAt=t+timedelta(seconds=4)))
    assert db.incidents(0, 1)[0]["closed_at"] is None
    assert counts(db)["jobs"] == 1 and db.claim("other") is None


def test_late_snapshot_pin_and_refresh(db):
    sample = Snapshot.model_validate_json((EXAMPLES/"observations.json").read_text())
    key = db.record(sample)
    first = db.receive(body())[0]
    start = body().alerts[0].startsAt
    late = db.receive(body(startsAt=start-timedelta(seconds=90)))[0]
    assert first["job_id"] == late["job_id"]
    db.cancel(first["job_id"])
    refreshed = db.restart(first["incident_id"])
    job = db.job(refreshed)
    assert job["snapshot_id"] == key
    assert job["anchor_at"] == start and job["partial_window"]
    assert job["window_start"].timestamp() == sample.window[0]
    assert job["window_end"].timestamp() == sample.decision
    db.cancel(refreshed)
    for pt in sample.points:
        pt.t += 5
    sample.decision += 5
    new_key = db.record(sample)
    with TestClient(app) as client:
        url = "/incidents/" + str(first["incident_id"]) + "/investigations"
        assert client.post(url + "?mode=unsupported").status_code == 422
        replay = client.post(url + "?mode=replay").raise_for_status().json()["job_id"]
        assert db.job(replay)["snapshot_id"] == key
        db.cancel(replay)
        latest = client.post(url).raise_for_status().json()["job_id"]
        assert db.job(latest)["snapshot_id"] == new_key
        assert db.job(first["job_id"])["snapshot_id"] == key


def test_batch_coalescing_keeps_receipt_ordinals(db):
    a = body(fingerprint="a").alerts[0]
    b = body(fingerprint="b").alerts[0]
    received = db.receive(Webhook(alerts=[a,b,a,b,a]))
    assert [r["deliveries"] for r in received] == [1,1,2,2,3]
    assert counts(db)["events"] == 2
    assert counts(db)["deliveries"] == 5
    assert db.incidents(0, 1)[0]["last_at"] == a.startsAt


def other_group(i):
    msg = body()
    msg.alerts[0].labels.group = f"shop{i}"
    return msg


def test_global_capacity_across_connections(db):
    for i in range(12):
        db.receive(other_group(i))
    gate = Barrier(12, timeout=5)

    def take(i):
        gate.wait()
        return db.claim(str(i))

    with ThreadPoolExecutor(12) as threads:
        owners = [a for a in threads.map(take, range(12)) if a]
    assert len({a.id for a in owners}) == len(owners) == 4
    assert db.claim("fifth") is None
    expire(db, owners[0])
    assert db.claim("replacement") and db.claim("sixth") is None
    with pytest.raises(LostLease):
        db.heartbeat(owners[0])
    assert db.cancel(owners[1].id)
    assert db.claim("replacement2") and db.claim("full") is None


def test_admission_is_atomic_and_retries_allowed(db):
    with db.connect() as conn:
        conn.execute("UPDATE queue_policy SET max_active=2, max_running=2")
    job = submit(db)
    with TestClient(build(db)) as api:
        msg = Webhook(alerts=[x.alerts[0] for x in [body(), other_group(1), other_group(2)]])
        rejected = api.post("/alerts", json=msg.model_dump(mode="json"))
        assert rejected.status_code == 429 and int(rejected.headers["Retry-After"]) > 0
        assert counts(db)["deliveries"] == counts(db)["jobs"] == 1
        db.receive(other_group(1))
        assert db.receive(body())[0]["deliveries"] == 2
        assert db.cancel(job)
        db.receive(other_group(2))
        path = f"/incidents/{db.job(job)['incident_id']}/investigations"
        assert api.post(path).status_code == 429
        assert counts(db)["jobs"] == 3


def test_health_and_metrics(db, monkeypatch):
    submit(db)
    db.claim("private_worker")
    with TestClient(build(db)) as api:
        assert api.get("/readyz").status_code == 200
        metrics = api.get("/metrics").text
        assert 'rca_jobs{state="running"} 1' in metrics
        assert "rca_active_leases 1" in metrics and "private_worker" not in metrics
        assert db.pool.get_stats()["pool_size"] <= 8
        def down():
            raise psycopg.OperationalError("database address and secret")
        monkeypatch.setattr(db, "connect", down)
        response = api.get("/readyz")
        assert response.status_code == 503 and "secret" not in response.text
    assert db.pool is None


@pytest.mark.parametrize("committed", [True, False])
def test_publish_connection_loss(db, monkeypatch, committed):
    job = submit(db)
    real = db.publish
    attempts = []

    def interrupt(*args):
        attempts.append(args[0].version)
        if committed or len(attempts) > 1:
            real(*args)
        if len(attempts) == 1:
            raise psycopg.OperationalError("ack lost")

    monkeypatch.setattr(db, "publish", interrupt)
    assert work(db, "A")
    assert attempts == ([1] if committed else [1, 1])
    assert db.job(job)["state"] == "succeeded"
    assert counts(db)["reports"] == counts(db)["executions"] == 1


def test_shutdown_while_idle_and_kill_with_child(db):
    db.record(Snapshot.model_validate_json((EXAMPLES / "observations.json").read_text()))
    job = submit(db)
    proc = subprocess.Popen([sys.executable, "-m", "lagscope.worker"])
    parent = psutil.Process(proc.pid)
    try:
        until = time.monotonic() + 10
        while time.monotonic() < until:
            children = parent.children()
            if children:
                break
            time.sleep(.01)
        else:
            pytest.fail("no inference process")
    finally:
        proc.kill()
        proc.wait()
    gone, alive = psutil.wait_procs(children, timeout=1.5)
    assert gone and not alive
    assert db.cancel(job)
    idle = subprocess.Popen([sys.executable, "-m", "lagscope.worker"])
    try:
        time.sleep(.7)
        idle.terminate()
        assert idle.wait(timeout=4) == 0
    finally:
        if idle.poll() is None:
            idle.kill()
            idle.wait()


def test_ingest_benchmark_deliveries():
    scalar = ingest.trial("pool", "duplicate", requests=8, concurrency=2)
    grouped = ingest.trial("pool_batch", "duplicate", requests=8, concurrency=2)
    assert grouped["db"] == scalar["db"]
    assert grouped["sql_calls"] < scalar["sql_calls"]
    distinct = ingest.trial("pool_batch", "distinct", requests=8, concurrency=2)
    assert distinct["db"]["events"] == 8 * distinct["batch"]
    assert distinct["db"]["executions"] == 0


def test_worker_recovers_after_real_pg_disconnect(db, monkeypatch):
    stop = Event()
    job = submit(db)
    original = db.claim
    calls = []

    def claim(holder):
        calls.append(holder)
        if len(calls) == 1:
            # Only this short-lived test connection is closed by PostgreSQL.
            with db.connect() as conn:
                conn.execute("SELECT pg_terminate_backend(pg_backend_pid())")
        stop.set()
        return original(holder)

    monkeypatch.setattr(db, "claim", claim)
    serve(db, "survivor", stop)
    assert calls == ["survivor"] * 2
    assert db.job(job)["state"] == "retry"
    assert db.job(job)["attempts"][0]["error"] == "worker_exit"


def test_checkout_path_rejects_unrelated_spans():
    runs = checkout.experiment(repeats=1)
    assert [r["diagnosis"]["finding"] for r in runs] == [
        "normal", "lock_wait", "statement_timeout", "pool_timeout", "downstream_timeout", "normal"
    ]
    for r in runs:
        assert len({e["trace"] for e in r["spans"]}) == 1
        assert r["diagnosis"]["async_causality"] == "unverified"
    spans = [s.copy() for s in runs[1]["spans"]]
    target = next(s for s in spans if s["name"] == "inventory.sql")
    target["trace"] = runs[0]["spans"][0]["trace"]
    assert checkout.diagnose(spans)["finding"] == "unverified"
    target["trace"] = runs[1]["spans"][0]["trace"]
    target["parent"] = None
    assert checkout.diagnose(spans)["finding"] == "unverified"


def test_detail_page_escapes_input_and_links_verified_evidence(db):
    snapshot = Snapshot.model_validate_json((EXAMPLES / "observations.json").read_text())
    db.record(snapshot)
    alert = body(annotations={"summary": "<script>bad()</script>"})
    job = db.receive(alert)[0]["job_id"]
    with TestClient(build(db)) as client:
        assert client.get("/ui").status_code == 200
        path = f"/ui/investigations/{job}"
        assert "queued" in client.get(path).text
        assert work(db, "ui", variant="D")
        page = client.get(path)
        assert "script-src 'none'" in page.headers["Content-Security-Policy"]
        assert "<script>" not in page.text and "&lt;script&gt;" in page.text
        assert "AGENT_INVESTIGATION" in page.text and "payment" in page.text
        assert "150" in page.text and "confirmed" in page.text
        for ref in db.job(job)["report"]["refs"]:
            assert f"/investigations/{job}/evidence/{ref}" in page.text


def test_concurrent_renewal_occupies_capacity_until_commit(db, monkeypatch):
    with db.connect() as conn:
        conn.execute("UPDATE queue_policy SET max_running=1")
    submit(db)
    db.receive(other_group(3))
    claim = db.claim("old")
    original = db.connect
    held = Event()
    released = Event()

    @contextmanager
    def delay_commit():
        with original() as conn:
            yield conn
            held.set()
            assert released.wait(5)

    # Simulate a renewal committed just after the previous lease would expire.
    with original() as conn:
        conn.execute("""UPDATE jobs SET lease_until=now()+interval '300 milliseconds',
                     due=now()+interval '300 milliseconds' WHERE id=%s""", (claim.id,))
    with ThreadPoolExecutor(2) as pool:
        monkeypatch.setattr(db, "connect", delay_commit)
        future = pool.submit(db.heartbeat, claim)
        try:
            assert held.wait(5)
            monkeypatch.setattr(db, "connect", original)
            with original() as conn:
                conn.execute("SELECT pg_sleep(.32)")
            competing = pool.submit(db.claim, "competitor")
            assert not competing.done()
            time.sleep(.08)
        finally:
            released.set()
        future.result()
        assert competing.result() is None
