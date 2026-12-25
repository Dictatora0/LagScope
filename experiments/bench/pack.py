"""Produce a portable, auditable upload for synthetic inference only."""
import gzip
import hashlib
import io
import json
import tarfile
from pathlib import Path

from experiments.bench.freeze import FAMILIES, case
from lagscope.events import digest

FILES = (
    "LICENSE", "NOTICE", "vendor/holmes/.git_archival.json",
    "experiments/__init__.py", "lagscope/runbook.v1.md", "lagscope/runbook.v2.md",
    "lagscope/sql/claim.sql", "lagscope/sql/001.sql",
    "lagscope/sql/002.sql", "lagscope/sql/003.sql", "lagscope/sql/004.sql",
    "experiments/requirements.txt", "experiments/requirements-db.txt", "experiments/requirements.lock",
    "experiments/bench/__init__.py", "experiments/bench/eval.py", "experiments/bench/score.py",
    "experiments/bench/freeze.py", "experiments/bench/remote.py", "experiments/bench/lab_model.py",
)


def synthetic(split: str) -> list[Path]:
    root = Path("experiments/bench/frozen")
    snapshots = root / f"{split}.jsonl"
    labels = root / f"{split}-truth.jsonl"
    rows = snapshots.read_text().splitlines()
    truth = labels.read_text().splitlines()
    offsets = [0] if split == "dev" else [100, 200, 300]
    if len(rows) != len(truth) or len(rows) != len(offsets) * len(FAMILIES):
        raise ValueError("incomplete evaluation set")
    for i, (row, label) in enumerate(zip(rows, truth)):
        group, pos = divmod(i, len(FAMILIES))
        expected, meta = case(list(FAMILIES)[pos], offsets[group] + pos)
        original = expected.model_dump(mode="json", exclude_none=True)
        if original != json.loads(row) or dict(key=digest(original), **meta) != json.loads(label):
            raise ValueError("only unmodified synthetic fixtures may be exported")
    return [snapshots, labels]


def package(dest: Path) -> Path:
    files = [Path(name) for name in FILES] + synthetic("dev") + synthetic("test")
    files += [p for p in Path("vendor/holmes").rglob("*") if p.suffix in {".py", ".jinja2", ".yaml"}]
    files += list(Path("lagscope").glob("*.py"))
    dest.mkdir(mode=0o700, parents=True, exist_ok=True)
    hashes = {}
    buf = io.BytesIO()
    with tarfile.open(fileobj=buf, mode="w") as tar:
        for path in sorted(files):
            if path.absolute() != path.resolve() or not path.is_file():
                raise ValueError(f"unexpected source {path}")
            data = path.read_bytes()
            name = (path.relative_to("vendor") if path.parts[0] == "vendor" else path).as_posix()
            entry = tarfile.TarInfo(name)
            entry.mode = 0o600
            entry.size = len(data)
            tar.addfile(entry, io.BytesIO(data))
            hashes[name] = hashlib.sha256(data).hexdigest()
    blob = gzip.compress(buf.getvalue(), mtime=0)
    key = hashlib.sha256(blob).hexdigest()
    out = dest / f"incident-{key[:16]}.tar.gz"
    out.write_bytes(blob)
    out.with_suffix(".manifest.json").write_text(json.dumps({"sha256": key, "files": hashes}, indent=2))
    return out


def probe_files(dest: Path) -> None:
    # Keep the later dev-only experiment separate from the frozen release.
    for name in ("lagscope/recheck.py", "experiments/bench/probe.py"):
        path = Path(name)
        if path.resolve() != path.absolute():
            raise ValueError("unexpected source")
        target = dest / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(path.read_bytes())


if __name__ == "__main__":
    print(package(Path(".rca/upload")))
    probe_files(Path(".rca/supplementary"))
