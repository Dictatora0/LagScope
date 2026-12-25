"""Evidence-only message investigations. No injection or scoring code here."""
import hashlib
import math
import time
from collections import Counter
from importlib import import_module
from statistics import median
from typing import Literal

from pydantic import Field

from lagscope.diagnosis import CORE, Proposal, Report, from_observations, verify
from lagscope.recheck import RecheckSession
from lagscope.telemetry import BudgetExceeded, Evidence, Snapshot, Strict

CATALOG = {
    "messages": ("Sample up to five completed message attempts. Returns batch key.", "attempts"),
    "spans": ("Read timed child operations for a returned batch key.", "ms"),
    "connections": ("Read pool gauges sampled during requests in the batch.", "slots"),
    "sessions": ("Read PostgreSQL wait samples during requests in the batch.", "backends"),
}
STAGES = {"row_lock": ("sql", "sessions"), "pool_exhaustion": ("acquire", "connections")}


class Verdict(Strict):
    component: Literal["inventory", "unknown"]
    mechanisms: list[Literal["row_lock", "pool_exhaustion"]] = Field(max_length=2)
    refs: list[str] = Field(max_length=4)


def observations(snap: Snapshot, name: str) -> list[dict]:
    # Fixed stratified selection by time, independent of duration or proposed mechanism.
    stamps = {p.t: p.sampled_ms or p.t*1000 for p in snap.visible()}
    left = snap.decision-3*snap.step
    start, end = stamps.get(left, left*1000), stamps.get(snap.decision, snap.decision*1000)
    population = []
    for msg in snap.messages or []:
        if msg.topic != snap.scope.topic or not start < msg.visible_ms <= end:
            continue
        consumers = [p for p in msg.segments if p.kind == "consumer" and p.trace == msg.trace]
        if len(consumers) != 1 or not start <= consumers[0].start <= consumers[0].stop <= msg.visible_ms:
            continue
        population.append((msg, consumers[0]))
    # Repeated or ambiguous attempts cannot count as independent observations.
    identities = Counter((m.partition,m.offset,m.delivery) for m,_ in population)
    traces = Counter(m.trace for m,_ in population)
    population = [(m,c) for m,c in population if traces[m.trace] == 1
                  and identities[m.partition,m.offset,m.delivery] == 1]
    population.sort(key=lambda x: x[1].start)
    n = len(population)
    sample = [population[math.floor((i+.5)*n/min(n,5))] for i in range(min(n,5))]
    batch = hashlib.sha256(str([m.trace for m,_ in sample]).encode()).hexdigest()[:8]
    result = []
    for m, root in sample:
        common = dict(t=root.stop//1000, trace=m.trace)
        if name == "messages":
            result.append(dict(**common, batch=batch, count=n, topic=m.topic, partition=m.partition,
                               offset=m.offset, order=m.order, attempt=m.delivery, committed=m.committed,
                               producer=m.producer, consumer=root.model_dump(exclude_none=True)))
        elif name == "spans":
            result.append(dict(**common, spans=[p.model_dump(exclude_none=True) for p in m.segments
                              if p.kind != "consumer" and start <= p.start <= p.stop <= m.visible_ms]))
        else:
            for w in m.witnesses:
                if start <= w.t <= min(m.visible_ms, end) and (w.size is not None) == (name == "connections"):
                    result.append(dict(t=w.t//1000, sample=w.model_dump(exclude_none=True)))
    return result


class Investigation(RecheckSession):
    def query(self, tool: str, parameters: dict) -> Evidence:
        if tool not in CATALOG:
            return super().query(tool, parameters)
        batch = parameters.get("batch")
        with self.lock:
            known = {r["batch"] for e in self.trace if e.tool == "messages" and e.status == "ok"
                     and not e.truncated for r in e.rows}
        valid = (not parameters if tool == "messages" else
                 set(parameters) == {"batch"} and isinstance(batch, str) and batch in known)
        evidence = self.perform(tool, {} if valid else {"invalid": True}, CATALOG,
                                lambda k: observations(self.snapshot, k))
        if valid and batch:
            evidence.query["batch"] = batch
        return evidence


def indexed(trace):
    return {e.tool: e for e in trace if e.tool in CATALOG and e.status == "ok" and not e.truncated}


def paths(data):
    details = {r["trace"]: r["spans"] for r in data["spans"].rows} if "spans" in data else {}
    if "messages" not in data:
        return
    for r in data["messages"].rows:
        segments = [r["consumer"], *details.get(r["trace"], [])]
        by = {s["kind"]: s for s in segments}
        if (len(segments) != len(by) or len({s["span"] for s in segments}) != len(by)
                or any(s["trace"] != r["trace"] or s["result"] != "ok" for s in segments)
                or not r["committed"] or r["attempt"] < 1 or r["producer"] != by["consumer"]["parent"]):
            continue
        edges = [("consumer", "client"), ("client", "server"), ("server", "acquire")]
        if "sql" in by:
            edges.append(("server", "sql"))
        if any(a not in by or b not in by or by[b]["parent"] != by[a]["span"]
               or not by[a]["start"] <= by[b]["start"] <= by[b]["stop"] <= by[a]["stop"]
               for a,b in edges):
            continue
        if "sql" in by and by["acquire"]["stop"] > by["sql"]["start"]:
            continue
        yield r, by


def duration(span):
    return span["stop"] - span["start"]


def matches(item, span, cause):
    if not (item["trace"] == span["trace"] and item["span"] == span["span"]
            and span["start"] <= item["t"] <= span["stop"]):
        return False
    if cause == "row_lock":
        return (span.get("pid") and item.get("pid") == span["pid"] and item.get("blocker")
                and item["blocker"] != span["pid"] and item.get("resource") == "inventory"
                and item.get("wait") == "Lock" and item.get("event") in ("transactionid", "tuple"))
    return item.get("size", 0) > 0 and item.get("busy") == item["size"] and item.get("queued",0) > 0


def proofs(data, cause):
    stage, signal = STAGES[cause]
    if signal not in data:
        return []
    hits = []
    for r, by in paths(data):
        if stage not in by:
            continue
        span = by[stage]
        total = duration(by["consumer"])
        if duration(span) < max(20, .55*total):
            continue
        for row in data[signal].rows:
            if matches(row["sample"], span, cause):
                hits.append(dict(message={k:r[k] for k in ("topic","partition","offset","order","attempt","trace")},
                                 propagation=[r["producer"], *(by[k]["span"] for k in ("consumer","client","server",stage))],
                                 stage=stage, wait_ms=duration(span), handler_ms=total,
                                 observation=row["sample"], stages_ms={k:duration(v) for k,v in by.items()}))
                break
    return hits


def decision(data):
    causes = [k for k in STAGES if proofs(data,k)]
    keys = {"messages","spans", *(STAGES[k][1] for k in causes)}
    return Verdict(mechanisms=causes, component="inventory" if causes else "unknown",
                   refs=[v.id for k,v in data.items() if k in keys])


def selected(data):
    return [tool for stage,tool in STAGES.values() if any(
        stage in by and duration(by[stage]) >= max(20,.55*duration(by["consumer"])) for _,by in paths(data))]


def deterministic(s, fixed):
    result = s.query("messages", {})
    if not result.rows or result.truncated:
        return decision({})
    args = {"batch":result.rows[0]["batch"]}
    s.query("spans", args)
    for name in (["sessions", "connections"] if fixed else selected(indexed(s.trace))):
        if s.remaining:
            s.query(name,args)
    return decision(indexed(s.trace))


def validate(s, core, proposal, reason=""):
    report = verify(s, core)
    info = dict(component=None, mechanisms=[], status="unverified", explains_backlog=False,
                alternatives=["row_lock","pool_exhaustion","handler_or_other_peer"],
                accepted=[], rejected=[], checks=[], stop=reason, proposal=proposal.model_dump() if proposal else None)
    report.version = "r3.1"
    report.investigation = info
    if not any(c.cause=="slow" and c.support for c in report.candidates):
        info.update(stop="first_level_only")
        return report
    report.next_checks.insert(0, "按消费尝试核对 HTTP 父子跨度及连接获取和 SQL 等待")
    if not proposal or not proposal.mechanisms:
        info["stop"] = reason or "no_supported_mechanism"
        return report
    ids = {e.id:e for e in s.trace}
    data = {}
    for ref in proposal.refs:
        e = ids.get(ref)
        if (not e or e.tool not in CATALOG or e.tool in data or e.attempt != s.attempt
                or e.scope != s.snapshot.scope or e.window != s.snapshot.window or e.source != s.snapshot.source
                or e.status != "ok" or e.truncated or e.rows != observations(s.snapshot,e.tool)):
            info.update(stop="invalid_reference",rejected=proposal.mechanisms)
            return report
        data[e.tool] = e
    base = data.get("messages")
    if not base or not base.rows or any(
        e.query != dict(group=s.snapshot.scope.group, limit=7,
                        **({} if k=="messages" else {"batch":base.rows[0]["batch"]})) for k,e in data.items()):
        info.update(stop="invalid_scope",rejected=proposal.mechanisms)
        return report
    used = set()
    hits = []
    for cause in dict.fromkeys(proposal.mechanisms):
        supported = proofs(data,cause) if proposal.component=="inventory" else []
        if not supported:
            info["rejected"].append(cause)
            continue
        used.update(("messages","spans",STAGES[cause][1]))
        hits.extend(supported)
        info["mechanisms"].append(cause)
        info["checks"].append(dict(cause=cause, matched=len(supported), example=supported[0]))
    if not hits:
        info["stop"] = "insufficient_link_or_wait"
        return report
    facts = report.facts
    # Service-time counterfactual for one serial consumer. Do not sum nested spans.
    durations = [duration(r["consumer"]) for r in base.rows]
    seconds = sum(durations)/1000
    relieved = seconds - sum(h["wait_ms"] for h in hits)/1000
    n = len(durations)
    unique = len({(h["message"]["partition"],h["message"]["offset"]) for h in hits})
    capacity = n/max(.001,seconds)
    restored = n/max(.001,relieved)
    enough = (facts["members"] == 1 and n >= 3 and unique/n >= .6 and facts["growth"] > 2
              and facts.get("processed",float("inf")) < facts["offered"]
              and facts["offered"] > capacity and restored >= facts["offered"]
              and facts["observation"][1]-facts["observation"][0] >= 3
              and abs(base.rows[0]["count"]-facts["processed"]*(facts["observation"][1]-facts["observation"][0])) <= 2)
    info.update(status="verified", component="inventory", explains_backlog=enough,
                stop="verified" if enough else "local_wait_only", sampled=n, affected=unique,
                capacity_per_s=round(capacity,2), without_wait_per_s=round(restored,2),
                accepted=[e.id for k,e in data.items() if k in used])
    report.refs.extend(info["accepted"])
    report.next_checks[0] = ("核对阻塞事务的持锁区间及其他等待者" if "row_lock" in info["mechanisms"]
                             else "核对连接持有时长和归还路径，尚不能判定泄漏")
    return report


def investigate(snapshot, attempt, arm, *, live=False, first_empty=False, replay=None, calls=7):
    started = time.monotonic()

    def read(name):
        nonlocal first_empty
        if name == "members" and first_empty:
            first_empty = False
            return []
        return snapshot.read(name)

    s = Investigation(snapshot, attempt, calls=calls, read=read, seconds=85 if live else 25)
    if live and snapshot.source != "synthetic":
        raise ValueError("local recordings only")
    transport = None
    proposal = None
    error = None
    try:
        if replay is not None:
            if arm != "E" or len(replay) > calls:
                raise ValueError("unexpected replay")
            # Immutable B observations, rebound to an isolated E attempt.
            s.trace = [Evidence.model_validate(e).model_copy(update={"attempt":attempt}) for e in replay]
            s.remaining -= len(s.trace)
            seed = {e.tool:e for e in s.trace if e.tool in CORE}
        else:
            seed = {k:s.query(k,{}) for k in ("members","offsets","metrics")}
        core = from_observations(seed)
        base = verify(s,core)
        upgrade = "slow" in core.causes
        reason = "first_level_only"
        if upgrade and arm != "A":
            try:
                if arm in ("B","C"):
                    proposal = deterministic(s, arm=="B")
                elif arm in ("D","E"):
                    if arm=="E" and replay is None:
                        deterministic(s,True)
                    adapter = import_module("lagscope.planner")
                    transport = adapter.Planner(s, live)
                    proposal = transport.decide(base, arm=="D")
                else:
                    raise ValueError("unsupported policy")
                reason = "no_supported_mechanism" if s.remaining else "read_limit"
            except Exception as exc:
                error = type(exc).__name__
                reason = "decision_failed"
        report = validate(s, core, proposal, reason)
        stats = dict(policy=arm, policy_version="r3.1", route="DEEP" if upgrade and arm!="A" else "CORE",
                     model=transport.model if transport else None, error=error, rechecks=s.rechecks,
                     parse_errors=transport.parse_errors if transport else [],
                     finish_reasons=transport.finish_reasons if transport else [],
                     rounds=transport.rounds if transport else 0, tool_calls=len(s.trace),
                     input_tokens=transport.inputs if transport else None,
                     output_tokens=transport.outputs if transport else None,
                     inference_ms=round(transport.inference_ms,3) if transport else 0,
                     tool_ms=round(sum(e.elapsed_ms for e in s.trace),3),
                     elapsed_ms=round((time.monotonic()-started)*1000,3),
                     steps=[dict(tool=e.tool, params=e.query, status=e.status, remaining=e.remaining,
                                 evidence=e.id, purpose=(CATALOG[e.tool][0] if e.tool in CATALOG else "verify primary signal"))
                            for e in s.trace])
        return dict(report=report.model_dump(mode="json"), proposal=core.model_dump(),
                    verdict=proposal.model_dump() if proposal else None,
                    evidence=[e.model_dump(mode="json") for e in s.trace], stats=stats)
    finally:
        s.close()
