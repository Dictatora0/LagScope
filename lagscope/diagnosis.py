"""Claims are proposals. Recompute using the cited, aligned offset series."""
from statistics import median
from typing import Literal

from pydantic import Field

from lagscope.telemetry import Evidence, Session, Strict

Cause = Literal["exit", "slow", "surge"]
State = Literal["confirmed", "normal", "insufficient"]
COMPONENT = {"exit": "consumer", "slow": "consumer", "surge": "producer"}
NEXT = {"exit": "核对消费组重平衡记录和实例退出时间",
        "slow": "按分区查处理耗时和下游等待时间",
        "surge": "核对订单生产请求量、批量重发和分区键分布"}
CORE = {"members", "offsets", "metrics"}


class Proposal(Strict):
    state: State
    causes: list[Cause] = Field(max_length=3)
    components: list[Literal["producer", "consumer"]] = Field(default_factory=list, max_length=3)
    refs: list[str] = Field(max_length=7)
    lag: int | None = None
    members: int | None = None
    offered: float | None = Field(default=None, allow_inf_nan=False)
    committed: float | None = Field(default=None, allow_inf_nan=False)
    onset: int | None = None


class Candidate(Strict):
    component: str
    cause: Cause
    support: list[str]
    against: list[str]


class Report(Strict):
    state: State = "insufficient"
    window: tuple[int, int]
    onset: int | None = None
    candidates: list[Candidate] = []
    facts: dict = {}
    missing: list[str] = []
    impact: list[str] = []
    next_checks: list[str] = []
    refs: list[str] = []
    version: str = "v2"
    investigation: dict | None = None


def changes(series: list[list[int]]) -> list[int]:
    if not series[0] or len({len(row) for row in series}) != 1:
        raise ValueError("partition set changed")
    diffs = [[b - a for a, b in zip(x, y)] for x, y in zip(series, series[1:])]
    if any(min(row) < 0 for row in diffs):
        raise ValueError("offset reset")
    return [sum(row) for row in diffs]


def measure(data: dict[str, Evidence], step: int) -> dict:
    # Seven aligned samples, one shared boundary. Use deltas, never sum gauges.
    rows = data["offsets"].rows
    times = [p["t"] for p in rows]
    if (len(times) != 7 or times[4] - times[3] < step
            or (times[4] - times[3]) % step
            or any(times[i] - times[i-1] != step for i in (1, 2, 3, 5, 6))):
        raise ValueError("sampling gap")
    for key in CORE:
        if [p["t"] for p in data[key].rows] != times or (times[0], times[-1]) != data[key].window:
            raise ValueError("misaligned windows")
    ends = [p["end"] for p in rows]
    commits = [p["commit"] for p in rows]
    incoming, outgoing = changes(ends), changes(commits)
    lag = [[a - b for a, b in zip(x, y, strict=True)] for x, y in zip(ends, commits)]
    if any(min(row) < 0 for row in lag):
        raise ValueError("impossible lag")
    lat = [r["handler"] for r in data["metrics"].rows]
    members = [r["members"] for r in data["members"].rows]
    if None in members or None in lat[1:4]:
        raise ValueError("missing baseline")
    gone = members[-3:] == [0, 0, 0]
    if not gone and None in lat[4:]:
        raise ValueError("missing handler")
    totals = list(map(sum, lag))
    base_in, base_out = sum(incoming[:3]) / (3 * step), sum(outgoing[:3]) / (3 * step)
    if min(base_in, base_out, median(lat[1:4]), min(members[:4])) <= 0:
        raise ValueError("invalid baseline")
    # An explicit prefix survives sliding rechecks. Never divide across a gap.
    begin = 3 if times[4] - times[3] == step else 4
    interval = times[-1] - times[begin]
    offered = sum(incoming[begin:]) / interval
    committed = sum(outgoing[begin:]) / interval
    metrics = data["metrics"].rows
    extra = {}
    counters = ("completed", "failed", "committed_count", "commit_errors")
    if any(r.get(k) is not None for r in metrics for k in counters):
        values = {k: [r.get(k) for r in metrics] for k in counters}
        if any(None in v or v != sorted(v) for v in values.values()):
            raise ValueError("incomplete or reset processing counters")
        delta = {k: v[-1] - v[begin] for k, v in values.items()}
        done = delta["completed"]
        if abs(delta["committed_count"] - sum(outgoing[begin:])) > 1:
            raise ValueError("commit count conflicts with offset deltas")
        base_rate = (values["completed"][3] - values["completed"][0]) / (3 * step)
        if base_rate <= 0:
            raise ValueError("no healthy processing baseline")
        extra = dict(processed=done / interval, base_processed=base_rate,
                     processing_failures=delta["failed"], commit_failures=delta["commit_errors"],
                     commit_wait_ms=metrics[-1].get("commit_ms"),
                     commit_gap=done > delta["committed_count"] + 1)
        if (done and gone) or (not gone and median(lat[4:]) >= median(lat[1:4]) * 1.5
                              and done / interval >= base_rate * .9):
            raise ValueError("handler and processing throughput conflict")
    first = next((times[i] for i in range(4, 7) if totals[i] > max(totals[:4])), None)
    api = [r["api"] for r in data["metrics"].rows]
    api_slow = None if None in api else median(api[-3:]) > 1.5 * median(api[1:4])
    return dict(**extra, baseline=[times[0], times[3]], observation=[times[begin], times[-1]],
                onset_upper_bound=begin == 4, base_in=base_in, base_out=base_out, base_ms=median(lat[1:4]),
                offered=offered, committed=committed,
                handler_ms=None if None in lat[4:] else median(lat[4:]),
                members=members[-1], sustained_zero=gone, active=min(members[-3:]) > 0,
                recovered=min(members[-2:]) > 0 and max(totals[-2:]) == 0,
                lag=totals[-1], partition_lag=lag[-1], growth=totals[-1] - totals[3],
                lag_series=totals, onset=first, api_slow=api_slow,
                skew=max(lag[-1]) / totals[-1] if totals[-1] else None)


def classify(f: dict) -> tuple[State, list[Cause]]:
    growing = f["growth"] > max(2, max(f["lag_series"][:4])) and f["onset"] is not None
    if not growing:
        if f["recovered"] or (f["active"] and f["lag"] <= max(2, max(f["lag_series"][:4]))):
            return "normal", []
        return "insufficient", []
    result: list[Cause] = []
    if f["sustained_zero"] and f["committed"] == 0 and f["offered"] > 0:
        result.append("exit")
    if (f["active"] and f["handler_ms"] >= f["base_ms"] * 1.5
            and not f.get("commit_gap") and not f.get("commit_failures")
            and f.get("processed", f["committed"]) < f.get("base_processed", f["base_out"]) * .85):
        result.append("slow")
    if f["active"] and f["offered"] >= f["base_in"] * 1.5 and f["committed"] < f["offered"]:
        result.append("surge")
    return ("confirmed", result) if result else ("insufficient", [])


def from_observations(data: dict[str, Evidence]) -> Proposal:
    """Derive a proposal from eligible tool observations only."""
    valid = {k: e for k, e in data.items() if e.status == "ok" and not e.truncated}
    result = Proposal(state="insufficient", causes=[], refs=[e.id for e in valid.values()])
    if CORE <= valid.keys():
        start, end = valid["offsets"].window
        try:
            facts = measure(valid, valid["metrics"].rows[0].get("step", (end - start) // 6))
        except (ValueError, KeyError, TypeError):
            return result
        result.state, result.causes = classify(facts)
        result.components = [COMPONENT[c] for c in result.causes]
        for key in ("lag", "members", "offered", "committed", "onset"):
            setattr(result, key, facts[key])
    return result


def reject(session: Session, reason: str) -> Report:
    return Report(window=session.snapshot.window, missing=[reason],
                  next_checks=["补采同窗成员、处理耗时和两次以上已提交位点，排查延迟提交"])


def verify(session: Session, proposal: Proposal) -> Report:
    snap = session.snapshot
    index = {e.id: e for e in session.trace}
    data: dict[str, Evidence] = {}
    for ref in proposal.refs:
        e = index.get(ref)
        if (not e or e.attempt != session.attempt or e.window != snap.window
                or e.scope != snap.scope or e.source != snap.source or e.status != "ok"
                or e.truncated or e.tool in data or e.query.get("group") != snap.scope.group
                or e.rows != snap.read(e.tool)):
            return reject(session, "invalid reference")
        data[e.tool] = e
    if not CORE <= data.keys():
        return reject(session, "missing " + ",".join(sorted(CORE - data.keys())))
    try:
        facts = measure(data, snap.step)
    except (KeyError, TypeError, ValueError) as exc:
        return reject(session, str(exc) if isinstance(exc, ValueError) else "incomplete offsets")
    state, causes = classify(facts)
    mismatches = [k for k in ("lag", "members", "onset") if facts[k] != getattr(proposal, k)]
    mismatches.extend(k for k in ("offered", "committed")
                      if getattr(proposal, k) is None or abs(facts[k] - getattr(proposal, k)) > .011)
    if proposal.components != [COMPONENT[c] for c in proposal.causes]:
        mismatches.append("components")
    if state != proposal.state or sorted(causes) != sorted(proposal.causes):
        mismatches.append("diagnosis")
    if mismatches:
        return reject(session, "claim mismatch " + ",".join(mismatches))
    refs = {k: v.id for k, v in data.items()}
    report = Report(state=state, window=snap.window, onset=facts["onset"],
                    facts=facts, refs=proposal.refs)
    if state == "confirmed":
        report.impact.append(f"{snap.scope.env}/{snap.scope.group} 消费滞后")
    if facts["api_slow"]:
        report.impact.append("订单 API 同窗变慢，异步积压对同步请求的影响未证实")
        peers = data.get("dependencies")
        if peers:
            report.facts["sync_peers"] = sorted({p["sync_peer"] for p in peers.rows if p["sync_peer"]})
        report.next_checks.append("核对同一请求的同步子跨度、排队和重试耗时")
    report.missing = sorted({"logs", "dependencies"} - data.keys())
    if facts["api_slow"] is None:
        report.missing.append("api latency")
    # Only attach a counterexample when the opposite signal was measured.
    for cause in COMPONENT:
        support = ["members", "offsets"] if cause == "exit" else ["members", "metrics", "offsets"]
        contrary = {
            "exit": ["members"] if facts["active"] or facts["recovered"] else [],
            "slow": ["metrics"] if facts["handler_ms"] and facts["handler_ms"] < 1.5 * facts["base_ms"] else [],
            "surge": ["offsets"] if facts["offered"] < 1.5 * facts["base_in"] else [],
        }[cause]
        report.candidates.append(Candidate(component=COMPONENT[cause], cause=cause,
                                           support=[refs[k] for k in support] if cause in causes else [],
                                           against=[refs[k] for k in contrary]))
    report.next_checks.extend(NEXT[c] for c in causes)
    if not causes:
        report.next_checks.append("延长观察窗口，复核再均衡与批量提交周期")
    if state == "insufficient":
        report.missing.append("sustained causal signal")
    return report
