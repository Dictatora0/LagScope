"""Shared paths for sealed evidence and new experiments. No production imports of this package."""
import json
import os
import re
from uuid import uuid4
from pathlib import Path

REFERENCE = Path("experiments/results")
RUNS = Path(".rca/runs")


def output(run: str) -> Path:
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,80}", run):
        raise ValueError("invalid run identifier")
    path = RUNS / run
    if path.resolve() != path.absolute():
        raise ValueError("output cannot be a symlink")
    return path


OUT = output(os.getenv("RCA_RUN") or uuid4().hex)


def save(path: Path, value) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("x") as stream:
        if path.suffix == ".jsonl":
            for row in value:
                print(json.dumps(row, ensure_ascii=False, default=str), file=stream)
        else:
            print(json.dumps(value, ensure_ascii=False, indent=2, default=str), file=stream)


def rows(path: Path) -> list[dict]:
    return [json.loads(line) for line in path.read_text().splitlines()]
