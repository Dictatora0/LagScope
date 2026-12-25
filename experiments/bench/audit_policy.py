"""Re-score the saved offline controls and lab trials without opening a model."""
import json
from collections import Counter
from hashlib import sha256

from experiments.bench.audit import read_rows, usage
from experiments.bench.compare import ARCHIVE as OUT, ARMS, HERE, metrics, pairs
from experiments.bench.score import score
from lagscope.diagnosis import COMPONENT
from lagscope.events import digest

LAB = OUT / "lab"


def check(rows: list[dict], samples: list[tuple[dict, dict]], arms) -> None:
    expected = [(a, data, label) for a in arms for data, label in samples]
    if not expected or len(rows) != len(expected):
        raise ValueError("missing results")
    for r, (arm, data, label) in zip(rows, expected, strict=True):
        if r["variant"] != arm or digest(data) != r["snapshot"] or r["snapshot"] != label["key"]:
            raise ValueError("pairing")
        for a, b in (("family", "family"), ("truth", "causes"), ("state", "state"), ("onset", "onset")):
            if r[a] != label[b]:
                raise ValueError("truth mismatch")
        expected_component = COMPONENT[r["truth"][0]] if r["truth"] else None
        if (r["source"] != data["source"] or r.get("step", data["step"]) != data["step"]
                or r["expected_component"] != expected_component):
            raise ValueError("source or component mismatch")
        if not 0 <= (r["tools"] or 0) <= 7 or not 0 <= (r["rounds"] or 0) <= 6:
            raise ValueError("budget exceeded")
        if r.get("added_refs", 0) and (r.get("supplement_error")
                or r["added_refs"] > len(r["supplement_tools"])):
            raise ValueError("unsupported references")


def lab(name: str, split: str) -> dict:
    folder = LAB / name
    result = json.loads((folder / "finished.json").read_text())
    model = json.loads((folder / "model.json").read_text())
    n = 30 if split == "test" else 2
    if result != dict(code=0, split=split, limit=n) or model["limit"] != n or model["split"] != split:
        raise ValueError("incomplete trial")
    if model["digest"] != json.loads((HERE.parent / "results/model/test/meta.json").read_text())["digest"]:
        raise ValueError("different model")
    data = read_rows(HERE / "frozen" / f"{split}.jsonl")
    truth = read_rows(HERE / "frozen" / f"{split}-truth.jsonl")
    samples = list(zip(data, truth, strict=True))[:n]
    raw = folder / f"{split}-live-hybrid.jsonl"
    if split == "test":
        receipt = (folder / "final-sha.txt").read_text().split()[0]
        if sha256(raw.read_bytes()).hexdigest() != receipt:
            raise ValueError("lab result checksum")
    rows = read_rows(raw)
    check(rows, samples, ["D"])
    if score(rows) != json.loads((folder / f"{split}-live-hybrid.json").read_text())["results"]["D"]:
        raise ValueError("score mismatch")
    requests = (folder / "http.txt").read_text().splitlines()
    if (len(requests) != sum(r["rounds"] or 0 for r in rows)
            or not all('POST' in line and '/v1/chat/completions' in line for line in requests)):
        raise ValueError("request mismatch")
    for r, (obs, _) in zip(rows, samples, strict=True):
        if r["rounds"] and r["model"] != model["model"]:
            raise ValueError("unexpected model")
        r["step"] = obs["step"]
        if r["time"] is not None and r["onset"] is not None:
            r["absolute_error_s"] = abs(r["time"] - r["onset"])
    return dict(metrics=metrics(rows), usage=usage(rows), http_requests=len(requests),
                new_evidence=sum((r.get("added_refs") or 0) > 0 for r in rows),
                extra_tool_runs=sum(bool(r.get("supplement_tools") or any(r.get("feedback") or []))
                                    for r in rows),
                failures=Counter(r["supplement_error"] for r in rows if r["supplement_error"]))


def audit() -> dict:
    result = {}
    for suite in ("recorded", "frozen", "shifted"):
        rows = read_rows(OUT / f"{suite}.jsonl")
        check(rows, pairs(suite), ARMS)
        saved = json.loads((OUT / f"{suite}.json").read_text())
        for key, value in saved["inputs"].items():
            if sha256((HERE / suite / key).read_bytes()).hexdigest() != value:
                raise ValueError("changed input")
        for arm in ARMS:
            if metrics([r for r in rows if r["variant"] == arm]) != saved["results"][arm]:
                raise ValueError("changed metrics")
        result[suite] = len(rows)
    result["test"] = lab("test", "test")
    return result


if __name__ == "__main__":
    summary = audit()
    print("Verified offline rows", sum(summary[k] for k in ("recorded", "frozen", "shifted")))
    for trial in ("test",):
        print(trial, summary[trial]["http_requests"], "requests", summary[trial]["new_evidence"],
              "enriched reports", summary[trial]["failures"])
