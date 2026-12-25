import json

import pytest

from experiments.bench import audit_policy, compare, shifted, eval as evaluation
from lagscope.telemetry import Snapshot
from experiments.bench.audit import ARMS, check_pairing, usage
from experiments.bench.freeze import FAMILIES, ROOT, case
from experiments.bench.score import openrca_example, score
from lagscope.engine import execute
from lagscope.events import digest


def test_frozen_inputs():
    sets = []
    for split in ["dev", "test"]:
        payloads = [json.loads(s) for s in (ROOT / f"{split}.jsonl").read_text().splitlines()]
        labels = [json.loads(s) for s in (ROOT / f"{split}-truth.jsonl").read_text().splitlines()]
        assert [digest(b) for b in payloads] == [s["key"] for s in labels]
        assert all(set(b) == {"scope", "source", "step", "decision", "points"} for b in payloads)
        assert all(p["t"] <= b["decision"] for b in payloads for p in b["points"])
        sets.append({s["key"] for s in labels})
    assert not sets[0] & sets[1]


@pytest.mark.parametrize("family", FAMILIES)
def test_families(family):
    snapshot, label = case(family, 59)
    output = execute(snapshot, "test", first_empty=label["first_empty"])
    report = output["report"]
    if family == "mild":
        assert report["state"] == "insufficient"
        return
    assert report["state"] == label["state"]
    assert [c["cause"] for c in report["candidates"] if c["support"]] == label["causes"]


def test_openrca_conversion():
    text = """The only predicted root cause component is orders
The only predicted root cause reason is high latency
The only root cause occurrence time is within 1 minutes (i.e., <=1min) of 2025-01-01 00:00:40"""
    assert openrca_example(text) == [dict(component="orders", reason="high latency", onset=1735689640)]
    with pytest.raises(ValueError):
        openrca_example("incomplete")


def test_independent_metrics_and_denominators():
    record = dict(prediction="confirmed", component="producer", expected_component="consumer",
                  truth=["exit"], predicted=["exit"], time=60, onset=0, state="confirmed",
                  elapsed_ms=1, tools=5, error=None)
    failed = dict(record, error="timeout", prediction=None, component=None, predicted=[], time=None)
    result = score([record, failed, dict(record, truth=["slow", "exit"]),
                    dict(record, truth=[], state="normal"), dict(failed, truth=[], state="insufficient")])
    assert result["component"] == [0, 2] and result["cause"] == [1, 2]
    assert result["time_60s"] == [1, 2] and result["joint_top1"] == [0, 2]
    assert result["false_positive"] == [1, 1] and result["refusal"] == [0, 1]
    assert result["multi_recall"] == [1, 2] and result["timeouts"] == 2


def test_audit_rejects_deleted_or_mispaired_rows():
    truth = [dict(key="id", family="healthy", causes=[], onset=None, state="normal")]
    rows = [dict(variant=v, snapshot="id", family="healthy", truth=[], onset=None,
                 state="normal", expected_component=None, error=None) for v in ARMS]
    check_pairing(rows, truth)
    assert usage(rows)["input_tokens"] == {"sum": None, "median": None, "observed": 0}
    for bad in (rows[:-1], rows[::-1], [*rows[:-1], dict(rows[-1], tools=8)],
                [*rows[:-1], dict(rows[-1], state="confirmed")]):
        with pytest.raises(ValueError):
            check_pairing(bad, truth)


@pytest.mark.parametrize(("family", "variant", "route", "reads", "state"), [
    ("handler", "A2", "RULE_ONLY", 3, "confirmed"),
    ("delayed", "A2", "INSUFFICIENT_EVIDENCE", 3, "insufficient"),
    ("delayed", "A3", "RULE_WITH_RECHECK", 4, "confirmed"),
    ("missing", "D", "INSUFFICIENT_EVIDENCE", 4, "insufficient"),
    ("mild", "A3", "PARTIAL_RESULT", 3, "insufficient"),
    ("rebalance", "D", "RULE_ONLY", 3, "normal"),
    ("both", "D", "RULE_ONLY", 3, "confirmed"),
    ("noise", "D", "AGENT_INVESTIGATION", 5, "normal"),
    ("mild", "D", "AGENT_INVESTIGATION", 5, "insufficient"),
])
def test_route_decision(family, variant, route, reads, state):
    snapshot, label = case(family, 60)
    out = execute(snapshot, "policy/1", variant=variant, first_empty=label["first_empty"])
    assert out["report"]["state"] == state
    assert out["stats"]["route"] == route
    assert out["stats"]["tool_calls"] == len(out["evidence"]) == reads
    assert out["stats"]["rechecks"] == int(reads == 4)
    if route == "AGENT_INVESTIGATION":
        assert out["stats"]["rounds"] == 2
        assert out["stats"]["feedback"][-1] == ["dependencies", "logs"]
        if family == "noise":
            assert out["report"]["facts"]["sync_peers"] == ["payment"]
    else:
        assert out["stats"]["rounds"] == 0 and out["stats"]["model"] is None
    if family == "mild":
        assert out["stats"]["outcome"] == "PARTIAL_RESULT"
        assert out["report"]["facts"]["growth"] > 0


def test_escalation_failure_preserves_verified_facts(monkeypatch):
    def throttle(*args, **kwargs):
        raise TimeoutError

    monkeypatch.setattr("lagscope.agent.investigate", throttle)
    snapshot, _ = case("handler", 61)
    out = execute(snapshot, "policy/1", variant="D")
    assert out["stats"]["supplement_error"] == "timeout"
    assert out["report"]["state"] == "confirmed"
    assert out["proposal"]["causes"] == ["slow"]
    assert len(out["report"]["refs"]) == 3
    assert "dependencies" in out["report"]["missing"]


def test_shifted_snapshot_identity_and_scores():
    from_inputs = shifted.load()
    seen = {json.loads(row)["key"] for split in ("dev", "test")
            for row in (ROOT / f"{split}-truth.jsonl").read_text().splitlines()}
    assert len(from_inputs) == 30
    for data, truth in from_inputs:
        assert truth["key"] == digest(data) and truth["key"] not in seen
        seen.add(truth["key"])
        assert not set(data) & {"family", "causes", "first_empty", "onset", "seed"}
        assert data["points"][-1]["t"] == data["decision"]
    assert {len(row[0]["points"][0]["end"]) for row in from_inputs} == {1, 3, 5}
    snap, label = from_inputs[0]
    row = compare.observation(Snapshot.model_validate(snap), label, "A1")
    assert row["variant"] == "A1" and row["rounds"] == 0
    assert compare.metrics([dict(row, time=row["onset"] + row["step"] + 1)])["time_step"] == [0, 1]
    assert compare.metrics([dict(row, time=row["onset"] + row["step"])])["time_step"] == [1, 1]


def test_hybrid_controller_is_separate_and_capped(tmp_path):
    evaluation.compare("dev", False, 1, ROOT, tmp_path, hybrid=True)
    rows = (tmp_path / "dev-offline-hybrid.jsonl").read_text().splitlines()
    assert len(rows) == 1
    row = json.loads(rows[0])
    assert row["variant"] == "D" and row["route"] == "RULE_ONLY"
    assert row["model"] is None and row["rounds"] == 0
    assert not (tmp_path / "dev-offline.jsonl").exists()


def test_policy_audit_rejects_changed_pairings():
    data, truth = shifted.load()[0]
    row = compare.observation(Snapshot.model_validate(data), truth, "A1")
    audit_policy.check([row], [(data, truth)], ["A1"])
    for edit in ({"snapshot": "wrong"}, {"variant": "A3"}, {"truth": []},
                 {"tools": 8}, {"step": -10}, {"rounds": 7}):
        with pytest.raises(ValueError):
            audit_policy.check([dict(row, **edit)], [(data, truth)], ["A1"])
    with pytest.raises(ValueError):
        audit_policy.check([], [(data, truth)], ["A1"])
