"""Local metrics. OpenRCA input conversion does not reproduce official scoring."""
import re
from datetime import datetime, timezone
from statistics import median


def openrca_example(scoring_points: str) -> list[dict]:
    components = re.findall(r"predicted root cause component is ([^\r\n]+)", scoring_points)
    reasons = re.findall(r"predicted root cause reason is ([^\r\n]+)", scoring_points)
    dates = re.findall(r"<=1min\) of ([^\r\n]+)", scoring_points)
    if not components or not (len(reasons) == len(components) == len(dates)):
        raise ValueError("expected aligned complete triples")
    return [{"component": c, "reason": r,
             "onset": int(datetime.strptime(t, "%Y-%m-%d %H:%M:%S").replace(tzinfo=timezone.utc).timestamp())}
            for c, r, t in zip(components, reasons, dates)]


def score(rows: list[dict]) -> dict:
    def rate(subset, predicate):
        return [sum(1 for row in subset if predicate(row)), len(subset)]

    def hit(r):
        return r["prediction"] == "confirmed" and r["predicted"][:1] == r["truth"]

    def correct_time(r):
        return r.get("time") is not None and abs(r["time"] - r["onset"]) <= 60

    single = [r for r in rows if len(r["truth"]) == 1]
    multi = [r for r in rows if len(r["truth"]) > 1]
    normal = [r for r in rows if r["state"] == "normal"]
    missing = [r for r in rows if r["state"] == "insufficient"]
    tp = sum(len(set(r["truth"]) & set(r["predicted"])) for r in multi)
    elapsed = [r["elapsed_ms"] for r in rows]
    return {
        "n": len(rows), "errors": sum(bool(r["error"]) for r in rows),
        "timeouts": sum(r["error"] == "timeout" for r in rows),
        "component": rate(single, lambda r: r["component"] == r["expected_component"]),
        "cause": rate(single, hit),
        "joint_top1": rate(single, lambda r: hit(r) and r["component"] == r["expected_component"]),
        "time_60s": rate(single, correct_time),
        "joint_with_time": rate(single, lambda r: hit(r) and correct_time(r)
                                and r["component"] == r["expected_component"]),
        "multi_precision": [tp, sum(len(set(r["predicted"])) for r in multi)],
        "multi_recall": [tp, sum(len(r["truth"]) for r in multi)],
        "false_positive": rate(normal, lambda r: r["prediction"] == "confirmed"),
        "refusal": rate(missing, lambda r: r["prediction"] == "insufficient" and not r["error"]),
        "coverage": rate(rows, lambda r: r["prediction"] in ("confirmed", "normal")),
        "median_wall_ms": round(median(elapsed), 3) if elapsed else None,
        "calls": sum(r["tools"] or 0 for r in rows),
    }
