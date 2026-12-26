"""R4 verification. Only scoped observations enter this module, never experiment truth."""
from time import monotonic

from lagscope.deep import investigate
from lagscope.diagnosis import Report
from lagscope.recording import Recording, request_digest
from lagscope.telemetry import Evidence, Snapshot


def indices(p):
    return p.partitions if hasattr(p, "partitions") else list(range(len(p.end or [])))


def serial(points, step):
    return (all(p.members == 1 for p in points)
            and all(b.t - a.t == step for a, b in zip(points, points[1:]))
            and len({x for p in points for x in getattr(p, "owners", [])}) <= 1
            and all(all(p.owners) and p.state == "STABLE" for p in points if hasattr(p, "owners")))


def linked(snap, msg, points):
    # A completed commit must lie between C before handling and C after the ACK.
    # The right edge is exclusive. E alone never proves a commit.
    roots = [s for s in msg.segments if s.kind == "consumer" and s.trace == msg.trace]
    if len(roots) != 1 or msg.topic != snap.scope.topic:
        return False
    for p in points:
        if (msg.partition not in indices(p) or len(p.commit or []) != len(indices(p))
                or len(p.end or []) != len(indices(p))):
            return False
    pairs = [(p.commit[indices(p).index(msg.partition)], p.end[indices(p).index(msg.partition)])
             for p in points]
    if any(c > e for c, e in pairs) or any(c > d or e > f for (c,e),(d,f) in zip(pairs,pairs[1:])):
        return False
    lower = [pair[0] for p, pair in zip(points, pairs) if (p.sampled_ms or p.t*1000) < roots[0].start]
    return bool(msg.committed and lower and lower[-1] <= msg.offset < pairs[-1][0])


def waits(snap, attempt):
    points = snap.visible()
    reasons = []
    selected = []
    for m in snap.messages or []:
        if not (snap.decision-3*snap.step)*1000 - 1000 < m.visible_ms <= snap.decision*1000:
            continue
        if (not m.committed and isinstance(snap, Recording) and any(
                (r.topic,r.partition,r.offset,r.order,r.trace) == (m.topic,m.partition,m.offset,m.order,m.trace)
                and trusted(r) for r in snap.receipts)):
            # Business completion is verified separately, never as a committed wait.
            continue
        if linked(snap, m, points):
            selected.append(m)
        else:
            reasons.append("message_outside_commit_range")
    # A Prometheus error counter is not a synchronized four-counter ledger.
    # Keep it in the partition timeline, separate from the legacy throughput test.
    metrics = points
    if isinstance(snap, Recording) and all(
            p.completed is None and p.failed is None and p.committed_count is None for p in points):
        metrics = [p.model_copy(update={"commit_errors":None}) for p in points]
    view = snap.model_copy(update={"messages":selected, "points":metrics})
    result = investigate(view, attempt, "C")
    report = Report.model_validate(result["report"])
    info = report.investigation
    roots = sorted((s.start,s.stop) for m in selected for s in m.segments if s.kind=="consumer")
    overlaps = any(a[1] > b[0] for a,b in zip(roots,roots[1:]))
    if not serial(points, snap.step) or overlaps:
        reasons.append("serial_topology_unproven")
        info["explains_backlog"] = False
        if info["mechanisms"]:
            info["stop"] = "local_wait_only"
        for field in ("capacity_per_s", "without_wait_per_s"):
            info.pop(field, None)
    if reasons and info["explains_backlog"]:
        info.update(explains_backlog=False, stop="local_wait_only")
    info["reasons"] = sorted(set(reasons))
    # A zero-member observation does not identify an exit mechanism.
    for candidate in report.candidates:
        if candidate.cause == "exit" and candidate.support:
            candidate.support = []
            report.state = "insufficient"
            info["reasons"].append("no_active_members")
    return report


def diagnose(snap: Snapshot, attempt: str):
    report = waits(snap, attempt)
    report.version = "r4"
    if isinstance(snap, Recording):
        partition_report(snap, report)
    return report


def evidence_for(snap, attempt):
    if not isinstance(snap, Recording):
        messages = None if snap.messages is None else [
            m for m in snap.messages if snap.window[0]*1000 <= m.visible_ms <= snap.decision*1000
            and all(s.stop <= m.visible_ms for s in m.segments)
            and all(w.t <= m.visible_ms for w in m.witnesses)]
        snap = snap.model_copy(update={"points":snap.visible(), "messages":messages})
    return Evidence(attempt=attempt, tool="recovery", scope=snap.scope, window=snap.window,
                    source=snap.source, unit="snapshot", query={"group": snap.scope.group},
                    status="ok", rows=[snap.model_dump(mode="json")])


def checked(snap, attempt, evidence):
    expected = evidence_for(snap, attempt)
    ignored = {"id", "elapsed_ms", "collected"}
    if (len(evidence) != 1 or evidence[0].model_dump(exclude=ignored) != expected.model_dump(exclude=ignored)):
        return Report(version="r4", window=snap.window, missing=["invalid_recovery_reference"])
    report = diagnose(snap, attempt)
    # All observations (including rejected messages) are reachable in this one
    # immutable evidence object. Never publish ephemeral inner-session IDs.
    refs = [evidence[0].id]
    report.refs = refs
    info = report.investigation
    for item in report.candidates:
        item.support = refs if item.support else []
        item.against = refs if item.against else []
    if info.get("proposal"):
        info["proposal"]["refs"] = refs
    info.update(accepted=refs if info["mechanisms"] else [], evidence=refs)
    return report


def run(snap, attempt):
    start = monotonic()
    evidence = evidence_for(snap, attempt)
    report = checked(snap, attempt, [evidence])
    return dict(report=report.model_dump(mode="json"), evidence=[evidence.model_dump(mode="json")],
                stats=dict(policy="tree", policy_version="r4", route="RECOVERY", rounds=0, tool_calls=1,
                           elapsed_ms=round(1000*(monotonic()-start), 3)))


def trusted(r):
    return (r.fingerprint == request_digest(r.order, r.sku) and r.outcome != "conflict"
            and r.result == {"order": r.order, "sku": r.sku, "quantity": 1})


def within(snap, event):
    """Use C before the event and E at first observation, not the final high watermark."""
    if event.topic != snap.scope.topic or event.at_ms < snap.points[0].sampled_ms:
        return False
    lower = None
    for point in snap.points:
        if event.partition not in point.partitions:
            return False
        i = point.partitions.index(event.partition)
        if point.sampled_ms < event.at_ms:
            lower = point.commit[i]
        if point.sampled_ms >= event.seen_ms:
            return max(lower or 0,point.earliest[i]) <= event.offset < point.end[i]
    return False


def conflicts(receipts, bad_range):
    # Reject contradictory identities before computing any exact progress.
    keys, orders, effects, log = {}, {}, set(), {}
    invalid = set()
    for r in receipts:
        key = r.partition, r.offset
        identity = key,r.actor,r.fingerprint
        old = keys.setdefault(r.request,identity)
        if old != identity:
            invalid.update((r.partition,old[0][0]))
        if log.setdefault(key,r.fingerprint) != r.fingerprint or not trusted(r):
            invalid.add(r.partition)
        previous = orders.setdefault(r.order,(r.partition,r.fingerprint))
        if (previous[1]!=r.fingerprint or (r.outcome=="applied" and r.order in effects)
                or id(r) in bad_range):
            invalid.update((r.partition,previous[0]))
        if r.outcome=="applied":
            effects.add(r.order)
    return invalid


def progress(snap, p, i, receipts, errors):
    number, end, commit = p.partitions[i], p.end[i], p.commit[i]
    missing = set(errors)
    if not snap.dense:
        missing.add("offset_continuity_unknown")
    if not p.complete:
        missing.add("incomplete_receipts")
    if not p.earliest[i] <= commit <= end:
        missing.add("invalid_commit")
    known = {}
    for r in receipts:
        if r.seen_ms > p.sampled_ms or r.partition != number:
            continue
        if r.topic != snap.scope.topic or r.offset >= end:
            missing.add("outside_log")
            continue
        if r.offset < commit:
            continue
        if not trusted(r) or known.setdefault(r.offset, r.fingerprint) != r.fingerprint:
            missing.add("inconsistent_receipt")
    frontier = commit
    while frontier in known:
        frontier += 1
    if len(known) != frontier - commit:
        missing.add("receipt_hole")
    exact = not missing
    return dict(t=p.t, sampled_ms=p.sampled_ms, partition=number, owner=p.owners[i], state=p.state,
                E=end, C=commit, D=frontier if exact else None, lag=end-commit if end >= commit else None,
                gap=frontier-commit if exact else None, unconfirmed=end-frontier if exact else None,
                verified_offsets=sorted(known) if missing else [], missing=sorted(missing))


def partition_report(snap, report):
    info = report.investigation
    signals, timeline, changes, repeats = set(), [], [], []
    previous = {}
    owners = {}
    faults = set()
    # Range checks depend on the first visible sample, never on a future C.
    bad_range = {id(r) for r in snap.receipts if r.at_ms >= snap.points[0].sampled_ms and not within(snap,r)}
    before = None
    for p in snap.points:
        if before:
            if p.t-before.t != snap.step or p.partitions != before.partitions:
                faults.add("observation_gap")
            for key in ("completed", "failed", "committed_count", "commit_errors"):
                a, b = getattr(before, key), getattr(p, key)
                if (a is None) != (b is None) or (a is not None and b < a):
                    faults.add("counter_discontinuity")
            if (p.commit_errors or 0) > (before.commit_errors or 0):
                signals.add("commit_failure")
            if p.members != before.members or p.state != before.state:
                signals.add("group_change")
        before = p
        for i, part in enumerate(p.partitions):
            old = previous.get(part)
            if old and (p.end[i] < old["E"] or p.commit[i] < old["C"]):
                faults.add("offset_reset")
        visible = [r for r in snap.receipts if r.seen_ms <= p.sampled_ms]
        invalid = conflicts(visible, bad_range)
        for i, part in enumerate(p.partitions):
            errors = faults | ({"inconsistent_receipt"} if part in invalid else set())
            row = progress(snap, p, i, visible, errors)
            timeline.append(row)
            old = previous.get(part)
            previous[part] = row
            owner = row["owner"]
            if owner and owner != owners.get(part):
                if part in owners:
                    changes.append(dict(t=p.t, partition=part, prior=owners[part], owner=owner))
                    signals.add("ownership_change")
                owners[part] = owner
            if p.t <= snap.baseline_end:
                continue
            if row["gap"]:
                signals.add("processed_uncommitted")
            if row["lag"] and sum(e > c for e,c in zip(p.end,p.commit)) == 1 and len(p.end) > 1:
                signals.add("partition_hotspot")
            if old and old["lag"] and row["lag"] and old["C"] == row["C"]:
                signals.add("commit_stall")
                if row["D"] == old["D"] and row["unconfirmed"]:
                    signals.add("processing_stall")
    by_offset, orders, requests = {}, {}, {}
    reasons = set(info["reasons"]) | {k for row in timeline for k in row["missing"]}
    for r in sorted(snap.receipts, key=lambda x: x.at_ms):
        if r.at_ms < snap.points[0].sampled_ms:
            continue
        if r.partition in invalid or not within(snap,r) or faults:
            reasons.add("receipt_rejected")
            continue
        key = r.partition, r.offset
        identity = (key, r.fingerprint, r.actor)
        if r.request in requests:
            if requests[r.request] == identity and r.outcome == "duplicate":
                signals.add("http_retry")
            else:
                reasons.add("ambiguous_request")
            continue
        requests[r.request] = identity
        first = by_offset.setdefault(key, r)
        if first is not r:
            if (first.fingerprint == r.fingerprint and r.outcome == "duplicate"
                    and first.outcome == "applied"):
                signals.update(["redelivery", "business_dedup"])
                repeats.append(dict(partition=r.partition, offset=r.offset, order=r.order, prior=first.actor,
                                    actor=r.actor, at_ms=r.at_ms, original=first.trace, trace=r.trace,
                                    result=r.result, request=r.request, first_request=first.request))
            else:
                reasons.add("ambiguous_redelivery")
        elif orders.setdefault(r.fingerprint, key) != key and r.outcome == "duplicate":
            signals.add("same_order_new_message")
    polls = {}
    for d in sorted(snap.deliveries, key=lambda x:x.at_ms):
        key = d.partition, d.offset
        if not within(snap,d) or faults:
            continue
        first = polls.setdefault(key,d)
        if (first.order == d.order and first.request != d.request and first.at_ms < d.at_ms
                and not any(row["request"] == d.request for row in repeats)):
            signals.add("redelivery")
            repeats.append(dict(partition=d.partition, offset=d.offset, order=d.order, prior=first.actor,
                                actor=d.actor, at_ms=d.at_ms, first_request=first.request, request=d.request))
    exits = [x.model_dump() for x in snap.exits if x.code < 0 and x.at_ms >= snap.window[0]*1000
             and any(x.actor in p.owners and p.sampled_ms <= x.at_ms for p in snap.points)
             and any(x.actor not in p.owners and p.sampled_ms >= x.at_ms and p.state == "STABLE"
                     for p in snap.points)]
    if exits:
        signals.add("consumer_crash")
    peak = max(sum(e-c for e,c in zip(p.end,p.commit)) for p in snap.points)
    tail = snap.points[-1]
    drained = (peak > 0 and not faults and tail.end == tail.commit
               and tail.state == "STABLE" and all(tail.owners))
    if drained:
        signals.add("lag_drained")
    applied = sum(r.outcome == "applied" and trusted(r) for r in snap.receipts)
    reconciled = not invalid and tail.complete and tail.debits == applied and not reasons.intersection(
        {"receipt_rejected", "ambiguous_request", "ambiguous_redelivery"})
    info.update(timeline=timeline, changes=changes, redeliveries=repeats, exits=exits, signals=sorted(signals),
                reasons=sorted(reasons), origin=snap.origin, peak=peak, drained=drained,
                inventory=dict(applied=applied, debits=tail.debits, reconciled=reconciled))
    report.onset = next((p.t for p in snap.points if p.t > snap.baseline_end and p.end != p.commit), None)
    report.missing = sorted(reasons.union(report.missing))
    if not report.facts:
        report.next_checks = ["核对各分区连续回执、组成员和提交记录"]
    # Commit throughput is not a proxy for processing while completed work is buffered.
    if "processed_uncommitted" in signals and "processed" not in report.facts:
        for candidate in report.candidates:
            if candidate.cause == "slow":
                candidate.support = []
        info["explains_backlog"] = False
    if faults:
        report.state = "insufficient"
    elif signals.intersection({"processed_uncommitted","ownership_change","redelivery","consumer_crash",
                               "commit_failure","processing_stall"}):
        report.state = "confirmed"
    elif drained:
        report.state = "normal"
