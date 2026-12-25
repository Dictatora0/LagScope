"""Compare rules and selective investigation. Isolated processes, no live endpoint."""
import json
from collections import Counter
from hashlib import sha256
from pathlib import Path
from statistics import median

from experiments.bench import shifted
from experiments.bench.eval import evaluate
from experiments.bench.score import score
from lagscope.events import digest
from lagscope.telemetry import Snapshot

HERE = Path(__file__).parent
ARCHIVE = HERE.parent / "results" / "regression" / "routing"
OUT = Path(".rca/runs/routing")
ARMS = ("A1", "A2", "A3", "D")


def observation(snap: Snapshot, label: dict, arm: str) -> dict:
    if arm not in ARMS:
        raise ValueError("unsupported arm")
    row = evaluate(snap, label, "A" if arm == "A1" else arm, False)
    row.update(variant=arm, step=snap.step)
    if arm == "A1":
        row.update(tools=0, rounds=0, route="DIRECT", rechecks=0)
    if row["time"] is not None and label["onset"] is not None:
        row["absolute_error_s"] = abs(row["time"] - label["onset"])
    return row


def metrics(rows: list[dict]) -> dict:
    out = score(rows)
    single = [r for r in rows if len(r["truth"]) == 1]
    errors = [r["absolute_error_s"] for r in single if "absolute_error_s" in r]
    in_step = [r for r in single if r["time"] is not None and abs(r["time"]-r["onset"]) <= r["step"]]
    out.update(
        time_step=[len(in_step), len(single)],
        joint_step=[sum(r["predicted"][:1] == r["truth"] and r["component"] == r["expected_component"]
                        for r in in_step), len(single)],
        median_absolute_error_s=median(errors) if errors else None, timed_samples=len(errors),
        rounds=sum(r["rounds"] or 0 for r in rows),
        rechecks=sum(r.get("rechecks", 0) for r in rows),
        supplements_failed=sum(bool(r.get("supplement_error")) for r in rows),
        escalations=sum(r.get("route") == "AGENT_INVESTIGATION" for r in rows),
        routes=Counter(r.get("route") for r in rows), tokens=None,
    )
    return out


def pairs(name: str) -> list[tuple[dict, dict]]:
    if name == "shifted":
        return shifted.load()
    data, labels = [[json.loads(x) for x in (HERE / name / f).read_text().splitlines()]
                    for f in ["test.jsonl", "test-truth.jsonl"]]
    return list(zip(data, labels, strict=True))


def run(name: str) -> None:
    samples = pairs(name)
    if not samples or any(digest(data) != label["key"] for data, label in samples):
        raise ValueError("invalid sample manifest")
    OUT.mkdir(parents=True, exist_ok=True)
    summary = {}
    with (OUT / f"{name}.jsonl").open("w") as stream:
        for arm in ARMS:
            rows = []
            for data, label in samples:
                row = observation(Snapshot.model_validate(data), label, arm)
                print(json.dumps(row), file=stream, flush=True)
                rows.append(row)
            summary[arm] = metrics(rows)
            print(name, arm, summary[arm]["joint_top1"], summary[arm]["calls"], flush=True)
    hashes = {p.name: sha256(p.read_bytes()).hexdigest() for p in (HERE / name).glob("test*.jsonl")}
    metadata = dict(inputs=hashes, transport="offline, D uses deterministic-v1 on escalation only",
                    source=samples[0][0]["source"], results=summary)
    (OUT / f"{name}.json").write_text(json.dumps(metadata, indent=2) + "\n")
    if any(v["errors"] or v["supplements_failed"] for v in summary.values()):
        raise SystemExit("see raw rows for errors")


if __name__ == "__main__":
    for suite in ("recorded", "frozen", "shifted"):
        run(suite)
