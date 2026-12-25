"""Replay the historical hybrid escalation predicate without calling a model."""
from lagscope.diagnosis import from_observations, verify
from lagscope.engine import outcome_for
from lagscope.events import digest
from lagscope.recheck import RecheckSession
from lagscope.telemetry import Snapshot
from experiments.bench.compare import ARCHIVE, pairs
from experiments.bench.rca import OUT, rows, save


def fixed(data, empty):
    snap = Snapshot.model_validate(data)

    def read(name):
        nonlocal empty
        if empty and name == "members":
            empty = False
            return []
        return snap.read(name)

    s = RecheckSession(snap, "control", read=read)
    try:
        obs = {k: s.query(k, {}) for k in ("members", "offsets", "metrics")}
        first = verify(s, from_observations(obs))
        supplement = []
        if first.facts.get("api_slow") or outcome_for(first) == "PARTIAL_RESULT":
            supplement = ["dependencies", "logs"]
            obs.update({k: s.query(k, {}) for k in supplement})
        proposal = from_observations(obs)
        final = verify(s, proposal)
        evidence = {e.id: e.tool for e in s.trace}
        return dict(prediction=final.state, predicted=proposal.causes,
                    component=next(iter(proposal.components), None),
                    time=final.onset, issues=final.missing, tools=len(s.trace),
                    supplement_tools=supplement, rechecks=s.rechecks,
                    added_refs=len(set(final.refs) - set(first.refs)),
                    proposal=proposal.model_dump(exclude={"refs"})), dict(
                        calls=[e.tool for e in s.trace], refs=[evidence[k] for k in final.refs],
                        signatures=sorted({(p.log, p.sync_peer) for p in snap.points if p.log and p.sync_peer})
                        if supplement else [])
    finally:
        s.close()


def compare():
    history = {r["snapshot"]: r for r in rows(ARCHIVE / "lab/test/test-live-hybrid.jsonl")}
    results = []
    for suite in ("frozen", "recorded"):
        for data, label in pairs(suite):
            key = digest(data)
            assert key == label["key"]
            actual, trace = fixed(data, label.get("first_empty", False))
            old = history.pop(key) if suite == "frozen" else None
            if old:
                old["supplement_tools"].sort()
            diff = {k: old.get(k) for k, v in actual.items() if old is not None and v != old.get(k)}
            results.append(dict(snapshot=key, suite=suite, computed=actual, **trace,
                                historical_differences=diff if old else None))
    assert not history
    return results


if __name__ == "__main__":
    data = compare()
    save(OUT / "control.jsonl", data)
    print(len(data), "rows,", sum(r["historical_differences"] == {} for r in data),
          "historical matches,", sum(bool(r["signatures"]) for r in data), "supplements")
