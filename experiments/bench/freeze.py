"""Generate blinded observations independently of the scoring manifest."""
import json
import random
from pathlib import Path

from lagscope.events import digest
from lagscope.telemetry import Point, Scope, Snapshot

ROOT = Path(__file__).parent / "frozen"
FAMILIES = {
    "exit": ["exit"], "handler": ["slow"], "load": ["surge"],
    "both": ["slow", "surge"], "noise": [], "healthy": [], "rebalance": [],
    "missing": [], "delayed": ["slow"], "mild": ["slow"],
}


def case(family: str, seed: int) -> tuple[Snapshot, dict]:
    rng = random.Random(seed)
    rate = rng.randrange(7, 24) * 2
    base = rng.randint(6, 15)
    step = rng.choice([5, 10, 15])
    origin = 1710000000 + seed * 3600 + rng.randint(1, 900)
    causes = FAMILIES[family]
    end = commit = 0
    series = []
    for i in range(7):
        active = i >= 4
        incoming = rate * (2 if active and "surge" in causes else 1)
        capacity = rate
        handler = base
        members = 2
        if active and "slow" in causes:
            handler = base * (1.35 if family == "mild" else 3)
            capacity = int(rate * (.8 if family == "mild" else .5))
        if active and family == "exit":
            members, capacity, handler = 0, 0, None
        if active and family == "missing":
            members, handler, capacity = None, None, 0
        if family == "rebalance":
            if i == 4:
                members, capacity = 0, 0
            if i == 5:
                capacity *= 2
        if i:
            end += incoming * step
            commit += capacity * step
        noisy = active and (family == "noise" or seed % 2 == 1)
        series.append(Point(t=origin+i*step, end=[end//2, end-end//2],
                            commit=[commit//2, commit-commit//2], members=members,
                            handler=handler, api=250 if noisy else 80,
                            log="request took 210ms" if noisy else None,
                            sync_peer="payment" if noisy else None, sync_ms=200 if noisy else None))
    snapshot = Snapshot(scope=Scope(env="lab", group="orders"), source="synthetic",
                        step=step, decision=series[-1].t, points=series)
    return snapshot, dict(family=family, seed=seed, causes=causes,
                          state="confirmed" if causes else "insufficient" if family == "missing" else "normal",
                          onset=series[4].t if causes else None, first_empty=family == "delayed")


def freeze() -> None:
    ROOT.mkdir(exist_ok=True)
    ids = set()
    for split, offsets in (("dev", [0]), ("test", [100, 200, 300])):
        with (ROOT / f"{split}.jsonl").open("w") as data, (ROOT / f"{split}-truth.jsonl").open("w") as labels:
            for n in offsets:
                for index, family in enumerate(FAMILIES):
                    snap, truth = case(family, n + index)
                    row = snap.model_dump(mode="json", exclude_none=True)
                    key = digest(row)
                    assert key not in ids
                    ids.add(key)
                    print(json.dumps(row, separators=(",", ":")), file=data)
                    print(json.dumps(dict(key=key, **truth)), file=labels)


if __name__ == "__main__":
    freeze()
