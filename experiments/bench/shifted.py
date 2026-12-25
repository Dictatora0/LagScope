"""Second synthetic distribution. Independent generator, no classifier imports."""
import json
import random
from pathlib import Path

from lagscope.events import digest
from lagscope.telemetry import Point, Scope, Snapshot

ROOT = Path(__file__).parent / "shifted"
FAMILIES = {
    "departure": ["exit"], "service": ["slow"], "burst": ["surge"],
    "combined": ["slow", "surge"], "recovering": [], "synchronous": [],
    "reset": [], "unobserved": [], "partial_slow": ["slow"], "delayed": ["surge"]
}


def generate():
    for run, (n, step, transition) in enumerate(((1, 4, 4), (3, 9, 5), (5, 18, 4))):
        for j, (family, causes) in enumerate(FAMILIES.items()):
            seed = 88000 + run * 100 + j
            rng = random.Random(seed)
            origin = 1728000000 + seed * 60
            rate = rng.randint(6, 30)
            base = rng.uniform(8, 20)
            ends = [rng.randint(900, 1700) for _ in range(n)]
            commits = ends.copy()
            points = []
            for i in range(7):
                on = i >= transition
                gone = on and "exit" in causes
                absent = on and family == "unobserved"
                pause = i == transition and family == "recovering"
                factor = 1.0
                if on and "slow" in causes:
                    factor = 1.32 if family == "partial_slow" else 2.35
                for k in range(n):
                    if not i:
                        continue
                    offered = int(rate * step * rng.uniform(.92, 1.08) * (1 if k else 1.8))
                    capacity = offered
                    if on and "surge" in causes:
                        offered = int(offered * (2.6 if k == 0 else 1.65))
                    if gone or pause or absent:
                        capacity = 0
                    if on and family == "recovering" and not pause:
                        capacity += ends[k] - commits[k]
                    if i == transition and family == "reset":
                        ends[k] = commits[k] = 0
                    ends[k] += offered
                    commits[k] += int(capacity / factor)
                sync = on and (family == "synchronous" or rng.random() < .28)
                points.append(Point(t=origin+i*step, end=ends.copy(), commit=commits.copy(),
                                    members=None if absent else 0 if gone or pause else min(n, 3),
                                    handler=None if gone else round(base * factor * rng.uniform(.97, 1.03), 2),
                                    api=380 if sync else rng.randint(65, 88),
                                    sync_peer="inventory" if sync else None,
                                    sync_ms=340 if sync else None, log="inventory read took 340ms" if sync else None))
            snap = Snapshot(scope=Scope(env="lab", group="orders"), source="synthetic",
                            step=step, decision=points[-1].t, points=points)
            data = snap.model_dump(mode="json", exclude_none=True)
            uncertain = family in {"reset", "unobserved"}
            yield data, dict(key=digest(data), family=family, seed=seed, causes=causes,
                             state="confirmed" if causes else "insufficient" if uncertain else "normal",
                             onset=points[transition].t - rng.randrange(step) if causes else None,
                             first_empty=family == "delayed")


def load() -> list[tuple[dict, dict]]:
    rows = [json.loads(x) for x in (ROOT / "test.jsonl").read_text().splitlines()]
    truth = [json.loads(x) for x in (ROOT / "test-truth.jsonl").read_text().splitlines()]
    paired = list(zip(rows, truth, strict=True))
    if paired != list(generate()):
        raise ValueError("changed fixture")
    return paired


if __name__ == "__main__":
    ROOT.mkdir(exist_ok=True)
    for i, name in enumerate(["test.jsonl", "test-truth.jsonl"]):
        with (ROOT / name).open("x") as stream:
            for pair in generate():
                print(json.dumps(pair[i], separators=(",", ":")), file=stream)
