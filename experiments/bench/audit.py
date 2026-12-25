"""Verify sample pairing and recompute summaries without calling an agent or a GPU."""
import json
from collections import Counter
from hashlib import sha256
from pathlib import Path
from statistics import median

from experiments.bench.score import score
from lagscope.diagnosis import COMPONENT
from lagscope.events import digest

ROOT = Path(__file__).parent
OUT = ROOT.parent / "results/regression"
ARMS = ("A", "B", "C-no-recheck", "C")


def read_rows(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def check_pairing(rows: list[dict], truth: list[dict]) -> None:
    if not truth or len(rows) != len(truth) * len(ARMS):
        raise ValueError("missing or extra predictions")
    for i, row in enumerate(rows):
        expected = truth[i // len(ARMS)]
        if row["snapshot"] != expected["key"] or row["variant"] != ARMS[i % len(ARMS)]:
            raise ValueError("mispaired sample or arm")
        for a, b in (("family", "family"), ("truth", "causes"), ("onset", "onset"), ("state", "state")):
            if row[a] != expected[b]:
                raise ValueError(f"label mismatch for {a}")
        component = COMPONENT[expected["causes"][0]] if expected["causes"] else None
        if row["expected_component"] != component:
            raise ValueError("component mismatch")
        if (row.get("tools") or 0) > 7 or (row.get("rounds") or 0) > 6:
            raise ValueError("investigation budget exceeded")


def usage(rows: list[dict]) -> dict:
    details = {}
    for k in ("input_tokens", "output_tokens", "tools", "rounds", "retries",
              "elapsed_ms", "investigation_ms", "queue_ms", "end_to_end_ms"):
        observed = [row[k] for row in rows if row.get(k) is not None]
        details[k] = {"observed": len(observed), "sum": round(sum(observed), 3) if observed else None,
                      "median": round(median(observed), 3) if observed else None}
    details["errors"] = dict(Counter(row["error"] for row in rows if row["error"]))
    return details


def details(folder: Path, dataset: Path, split: str, live: bool) -> dict:
    snapshots = read_rows(dataset / f"{split}.jsonl")
    truth = read_rows(dataset / f"{split}-truth.jsonl")
    if [digest(d) for d in snapshots] != [r["key"] for r in truth]:
        raise ValueError("source mismatch")
    stem = split + ("-live" if live else "-offline")
    path = folder / f"{stem}.jsonl"
    rows = read_rows(path)
    if live:
        spec = json.loads((folder / "model.json").read_text())
        if spec["split"] != split or not 0 < spec["limit"] <= len(truth):
            raise ValueError("sample limit mismatch")
        truth = truth[:spec["limit"]]
        for row in rows:
            if row["variant"] != "A" and row["model"] is not None:
                if (row["model"] != spec["model"] or row["temperature"] != 0
                        or row.get("reasoning_effort") != spec.get("reasoning_effort")):
                    raise ValueError("inconsistent model configuration")
    check_pairing(rows, truth)
    groups = {k: [row for row in rows if row["variant"] == k] for k in ARMS}
    scores = {k: score(arm) for k, arm in groups.items()}
    if scores != json.loads((folder / f"{stem}.json").read_text())["results"]:
        raise ValueError("summary differs from raw data")
    return {"rows": len(rows), "sha256": sha256(path.read_bytes()).hexdigest(),
            "usage": {k: usage(arm) for k, arm in groups.items()}}


def verify_server(folder: Path, audit: dict) -> None:
    data = folder / "frozen"
    receipt = (data / "receipt.txt").read_text()
    manifest = json.loads((folder / "manifest.json").read_text())
    if manifest["sha256"] not in receipt or audit["sha256"] not in receipt:
        raise ValueError("mismatched server receipt")
    requests = (data / "requests.txt").read_text().splitlines()
    if len(requests) != sum(audit["usage"][arm]["rounds"]["sum"] for arm in ARMS[1:]):
        raise ValueError("server request count mismatch")
    observations = folder / "requery" / "observations.jsonl"
    if sha256(observations.read_bytes()).hexdigest() not in (observations.parent / "checksums.txt").read_text():
        raise ValueError("supplementary observation checksum mismatch")
    probes = read_rows(observations)
    expected = {(r["key"], mode) for r in read_rows(ROOT / "frozen/dev-truth.jsonl")
                if r["family"] in {"delayed", "missing"} for mode in (True, False)}
    if len(probes) != 4 or {(r["snapshot"], r["supplementary"]) for r in probes} != expected:
        raise ValueError("missing supplementary pair")
    for row in probes:
        trace = row["trace"]
        refs = {e["id"] for e in trace if e["attempt"] == "dev/1" and e["status"] == "ok"}
        if len(trace) > 7 or not set(row["report"]["refs"]) <= refs:
            raise ValueError("invalid supplementary evidence")
    print(len(requests), "model requests and", len(probes), "supplementary observations checked")


def main() -> None:
    frozen = ROOT / "frozen"
    result = {split: details(OUT, frozen, split, False) for split in ("dev", "test")}
    result["native"] = details(OUT/"recorded", ROOT/"recorded", "test", False)
    result["compose"] = details(OUT/"compose", OUT/"compose", "test", False)
    for folder in sorted((OUT/"server").glob("*")):
        if (folder / "model.json").exists() and folder.name != "requery":
            split = json.loads((folder / "model.json").read_text())["split"]
            result[folder.name] = details(folder, frozen, split, True)
    if "frozen" in result:
        verify_server(OUT / "server", result["frozen"])
    for name, group in result.items():
        print(name, group["rows"], "paired rows checked")


if __name__ == "__main__":
    main()
