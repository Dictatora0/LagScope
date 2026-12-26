"""Trusted operator CLI. Paths are never accepted by the API or the model."""
import argparse
import json
from pathlib import Path

from lagscope.store import Store
from lagscope.recording import decode


def load(path: Path, store: Store) -> None:
    if path.stat().st_size > 5_000_000:
        raise ValueError("recording too large")
    content = path.read_text()
    for row in content.splitlines() if path.suffix == ".jsonl" else [content]:
        snap = decode(json.loads(row))
        print(snap.scope.group, snap.window, store.record(snap))


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("path", type=Path)
    load(parser.parse_args().path, Store())
