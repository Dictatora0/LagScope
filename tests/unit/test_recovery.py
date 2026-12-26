from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from datetime import datetime, timezone

import pytest
import requests
from fastapi.testclient import TestClient

from experiments.bench.db import isolated
from experiments.bench.rca import REFERENCE
from experiments.lab.inventory import Inventory
from lagscope.api import build
from lagscope.engine import execute
from lagscope.events import Webhook
from lagscope.store import Overloaded
from lagscope.recording import Frame, Receipt, Recording, request_digest
from lagscope.telemetry import Evidence, Snapshot
from lagscope.worker import checked_report, work


def test_conflicting_and_concurrent_orders():
    with isolated() as db, ExitStack() as stack:
        inv = Inventory(stack, db)
        with ThreadPoolExecutor(6) as pool:
            results = list(pool.map(lambda _: inv.reserve("x", 1), range(12)))
        assert results[0] and all(r == results[0] for r in results)
        with pytest.raises(requests.HTTPError, match="409"):
            inv.request("x", 2, None)
        with db.connect() as conn:
            assert [r["qty"] for r in conn.execute("SELECT qty FROM inventory ORDER BY sku")] == [99999, 100000]
            assert conn.execute("SELECT count(*) n FROM receipts WHERE outcome='conflict'").fetchone()["n"] == 1


@pytest.mark.parametrize("change", ["valid", "offset", "partition", "members", "unrelated"])
def test_r4_recorded_wait(change):
    snap = Snapshot.model_validate_json((REFERENCE/"captures/run-00/snapshot.json").read_bytes())
    for m in snap.messages:
        if change == "offset":
            m.offset += 100000
        if change == "partition":
            m.partition = 99
        if change == "unrelated":
            for w in m.witnesses:
                w.trace = "unrelated"
    if change == "members":
        snap.points[-3].members = 2
    report = execute(snap, "job/1", "R4")["report"]
    assert report["version"] == "r4"
    info = report["investigation"]
    assert bool(info["mechanisms"]) == (change in {"valid", "members"})
    assert info["explains_backlog"] == (change == "valid")
    if change in {"partition", "offset", "members"}:
        assert info["reasons"]


def recording():
    scope = dict(env="test", cluster="local", topic="orders", group="g")
    points = [Frame(t=t, sampled_ms=t*1000, members=1, partitions=[3], owners=["A"],
                    earliest=[0], state="STABLE", complete=True, end=[t if t<5 else 9],
                    commit=[min(t, 4)], completed=t, commit_errors=0) for t in range(1, 8)]
    receipts = [Receipt(topic="orders", partition=3, offset=i, actor="A", request=str(i),
                        order=str(i), sku=1, fingerprint=request_digest(str(i),1),
                        outcome="applied", trace=f"t{i}", at_ms=4700, seen_ms=5000,
                        result=dict(order=str(i),sku=1,quantity=1)) for i in (4, 5, 6)]
    return Recording(scope=scope, step=1, decision=7, baseline_end=4, origin="fixture",
                     source="synthetic", points=points, dense=True, receipts=receipts)


@pytest.mark.parametrize("invalid", ["none", "hole", "absent", "reset", "sparse", "conflict", "offset_reset"])
def test_split(invalid):
    snap = recording()
    if invalid == "hole":
        snap.receipts.pop(1)
    if invalid == "absent":
        snap.points[-1].complete = False
    if invalid == "reset":
        snap.points[-1].completed = 0
    if invalid == "sparse":
        snap.dense = False
    if invalid == "conflict":
        snap.receipts[0].outcome = "conflict"
    if invalid == "offset_reset":
        snap.points[-2].commit = [5]
    info = execute(snap,"j/2","R4")["report"]["investigation"]
    tail = info["timeline"][-1]
    assert tail["lag"] == 5
    if invalid == "none":
        assert (tail["D"],tail["unconfirmed"],tail["gap"]) == (7,2,3)
        assert "processed_uncommitted" in info["signals"]
    else:
        assert tail["D"] is None and tail["missing"]


def test_receipt_identity_and_recheck():
    snap = recording()
    a = snap.receipts[0]
    snap.receipts.append(a.model_copy(update=dict(outcome="duplicate")))
    snap.points[-1].commit_errors = 1
    snap.points[-2].owners = [None]
    snap.points[-1].owners = ["B"]
    result = execute(snap, "job/1", "R4")
    i = result["report"]["investigation"]
    assert not i["redeliveries"] and "http_retry" in i["signals"]
    assert {"commit_failure","ownership_change"} <= set(i["signals"])
    assert "consumer_crash" not in i["signals"]
    snap.receipts.append(a.model_copy(update=dict(outcome="duplicate",request="again",actor="B",
                                                 at_ms=6600,seen_ms=7000,trace="other")))
    result = execute(snap, "job/1", "R4")
    assert len(result["report"]["investigation"]["redeliveries"]) == 1
    evidence = [Evidence.model_validate(e) for e in result["evidence"]]
    result["report"]["investigation"]["signals"] = ["fabricated"]
    assert "fabricated" not in checked_report(snap, "job/1", result, evidence).investigation["signals"]
    evidence[0].rows[0]["dense"] = False
    assert checked_report(snap, "job/1", result, evidence).state == "insufficient"


@pytest.mark.parametrize("waiting", [8, 100])
def test_head_of_line_and_metrics(waiting):
    with isolated() as db:
        def alert(n, scoped=True):
            labels = dict(env="lab", group=f"group{n}",alertname="OrderEventLag")
            if scoped:
                labels.update(cluster="lab",topic="orders")
            return dict(labels=labels,status="firing",startsAt=datetime.now(timezone.utc))
        db.receive(Webhook(alerts=[alert(i) for i in range(waiting)]))
        ready = db.receive(Webhook(alerts=[alert(waiting,False)]))[0]["job_id"]
        assert f"rca_waiting_observation {waiting}\n" in db.metrics()
        assert "rca_runnable 1\n" in db.metrics()
        assert db.claim("worker").id == ready
        assert db.claim("next") is None
        with db.connect() as conn:
            conn.execute("UPDATE queue_policy SET max_active=%s",(waiting+1,))
        with pytest.raises(Overloaded):
            db.receive(Webhook(alerts=[alert(101)]))
        assert "rca_overload_total 1\n" in db.metrics()


def test_pre_transaction_redelivery_no_dedup():
    data = recording().model_dump()
    base = dict(order="7",topic="orders",partition=3,offset=7)
    data["deliveries"] = [dict(**base,actor="A",request="one",at_ms=4100,seen_ms=5000),
                          dict(**base,actor="B",request="two",at_ms=6300,seen_ms=7000)]
    data["points"][-1]["owners"] = ["B"]
    report = execute(Recording.model_validate(data),"job/2","R4")["report"]
    signals = report["investigation"]["signals"]
    assert "redelivery" in signals and "business_dedup" not in signals


def test_ui_recovery_history_and_evidence():
    with isolated() as db, TestClient(build(db)) as http:
        snap = recording()
        db.record(snap)
        labels = dict(**snap.scope.model_dump(),alertname="OrderEventLag")
        incident = db.receive(Webhook(alerts=[dict(labels=labels,status="firing",
                                        startsAt=datetime.fromtimestamp(5,timezone.utc))]))[0]
        assert work(db,"demo",variant="R4")
        detail = http.get(f"/ui/incidents/{incident['incident_id']}").raise_for_status()
        assert "已处理未提交" in detail.text and "契约替身" in detail.text
        assert "<svg" in detail.text and "分区 3" in detail.text
        job = db.job(incident["job_id"])
        for ref in job["report"]["refs"]:
            assert f'/investigations/{job["id"]}/evidence/{ref}' in detail.text
        db.restart(incident["incident_id"],"replay")
        assert work(db,"demo",variant="R4")
        assert "历史快照对照" in http.get(f"/ui/incidents/{incident['incident_id']}").text


def test_new_order_still_has_real_lock_witness():
    with isolated() as db, ExitStack() as stack:
        service = Inventory(stack,db)
        w = service.request("held",1,"lock")
        assert w.wait == "Lock" and w.pid != w.blocker


def test_scoped_wait_with_prometheus_counter_only():
    source = Snapshot.model_validate_json((REFERENCE/"captures/run-00/snapshot.json").read_bytes())
    data = source.model_dump()
    for p in data["points"]:
        p.update(partitions=[0,1], owners=["A","A"],earliest=[0,0],state="STABLE",
                 completed=None, committed_count=None, failed=None)
    report = execute(Recording(**data,origin="fixture"),"j/1","R4")["report"]
    assert report["investigation"]["mechanisms"] == ["row_lock"]


def test_receipt_with_foreign_topic_never_used():
    snap = recording()
    snap.receipts[1].topic = "foreign"
    result = execute(snap, "job/1", "R4")["report"]["investigation"]
    assert result["timeline"][-1]["D"] is None
    assert not result["inventory"]["reconciled"]


@pytest.mark.parametrize("fault",["request","order","stale","ahead"])
def test_receipt_boundaries_and_unique_effect(fault):
    snap = recording()
    snap.points[-1].debits = 3
    if fault=="request":
        snap.receipts[1].request = snap.receipts[0].request
    elif fault=="order":
        snap.receipts[1] = snap.receipts[0].model_copy(update={"offset":5,"request":"other"})
    elif fault=="ahead":
        snap.receipts[1].seen_ms = 3000
        snap.receipts[1].at_ms = 2900
    else:
        a = snap.receipts[0].model_copy(update=dict(offset=0,at_ms=1,seen_ms=5000,request="old"))
        snap.receipts = [a,a.model_copy(update=dict(outcome="duplicate",request="repeat"))]
    info = execute(snap,"job/1","R4")["report"]["investigation"]
    if fault=="stale":
        assert "redelivery" not in info["signals"]
    else:
        assert info["timeline"][-1]["D"] is None and not info["inventory"]["reconciled"]


def test_future_hidden_from_legacy_evidence():
    snap = Snapshot.model_validate_json((REFERENCE/"captures/run-00/snapshot.json").read_bytes())
    snap.points.append(snap.points[-1].model_copy(update={"t":snap.decision+2}))
    snap.messages.append(snap.messages[-1].model_copy(update={"visible_ms":snap.decision*1000+3000}))
    raw = execute(snap,"j/1","R4")["evidence"][0]["rows"][0]
    assert all(p["t"] <= snap.decision for p in raw["points"])
    assert all(m["visible_ms"] <= snap.decision*1000 for m in raw["messages"])


def test_processing_tracks_end_during_delayed_batch():
    snap = recording()
    for i,p in enumerate(snap.points[4:]):
        p.end = [5+i]
        snap.receipts[i].at_ms = p.t*1000-100
        snap.receipts[i].seen_ms = p.sampled_ms
    info = execute(snap,"ctrl/1","R4")["report"]["investigation"]
    assert "processed_uncommitted" in info["signals"] and "processing_stall" not in info["signals"]
    assert all(row["D"]==row["E"] for row in info["timeline"])


def test_do_not_infer_serial_capacity_from_overlapping_handlers():
    snap = Snapshot.model_validate_json((REFERENCE/"captures/run-00/snapshot.json").read_bytes())
    root = next(s for s in snap.messages[-2].segments if s.kind=="consumer")
    other = next(s for s in snap.messages[-1].segments if s.kind=="consumer")
    other.start = root.stop-2
    report = execute(snap,"q/1","R4")["report"]
    assert not report["investigation"]["explains_backlog"]


def test_late_commit_is_not_a_slow_handler_diagnosis():
    snap = recording()
    for i,p in enumerate(snap.points):
        p.handler = 1 if i<4 else 10
        p.completed = None
        if i>=4:
            p.end = [5+i-4]
            snap.receipts[i-4].at_ms = p.t*1000-100
            snap.receipts[i-4].seen_ms = p.sampled_ms
    report = execute(snap,"ctrl/1","R4")["report"]
    assert not any(c["support"] for c in report["candidates"] if c["cause"]=="slow")


def test_r4_worker_refuses_child_policy_downgrade():
    snap = Snapshot.model_validate_json((REFERENCE/"captures/run-00/snapshot.json").read_bytes())
    for message in snap.messages:
        message.offset += 100000
    result = execute(snap, "j/1", "R3C")
    evidence = [Evidence.model_validate(e) for e in result["evidence"]]
    assert result["report"]["investigation"]["explains_backlog"]
    assert checked_report(snap, "j/1", result, evidence, variant="R4").state == "insufficient"


def test_response_lost_after_commit_and_retry():
    with isolated() as db, ExitStack() as stack:
        inv = Inventory(stack,db)
        meta = dict(actor="A",topic="orders",partition=0,offset=4,request="original")
        # Discard the committed response and replay this exact delivery.
        inv.reserve("lost",1,meta)
        result = inv.reserve("lost",1,meta)
        assert result == {"order":"lost","sku":1,"quantity":1}
        with db.connect() as conn:
            rows = conn.execute("SELECT request, outcome FROM receipts ORDER BY id").fetchall()
            assert rows == [dict(request="original",outcome=k) for k in ("applied","duplicate")]
            assert conn.execute("SELECT qty FROM inventory WHERE sku=1").fetchone()["qty"] == 99999


def test_distinct_message_with_existing_order():
    snap = recording()
    a = snap.receipts[0]
    snap.receipts.append(a.model_copy(update=dict(offset=7,request="new",outcome="duplicate")))
    info = execute(snap,"j/1","R4")["report"]["investigation"]
    assert "same_order_new_message" in info["signals"] and not info["redeliveries"]
