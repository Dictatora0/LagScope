"""Parent keeps labels. A child receives only one snapshot, policy and optional fixed observations."""
import argparse
import json
import os
import subprocess
import sys
import time
from pathlib import Path

from lagscope.deep import investigate
from lagscope.telemetry import Snapshot
from experiments.bench.rca import OUT


def run_one(snapshot, arm, live=False, replay=None):
    if live and snapshot.source!="synthetic":
        raise ValueError("lab contract")
    start = time.monotonic()
    try:
        if live and arm in ("D","E"):
            cmd = [sys.executable,"-m","experiments.bench.rca.experiment","--child"]
            proc = subprocess.run(cmd, timeout=95, capture_output=True, check=True, text=True,
                        input=json.dumps(dict(snapshot=snapshot.model_dump(), arm=arm, replay=replay)))
            result = json.loads(proc.stdout)
        else:
            result = investigate(snapshot,"session/"+arm,arm,replay=replay)
    except Exception as exc:
        result = dict(error=type(exc).__name__,stats={"rounds":None,"tool_calls":None},evidence=[])
    return dict(arm=arm, wall_ms=round((time.monotonic()-start)*1000,3),**result)


def run(samples, path, live=False):
    path.parent.mkdir(exist_ok=True,parents=True)
    with path.open("x") as f:
        for key,snap in samples:
            fixed=None
            for arm in "ABCDE":
                row=run_one(snap,arm,live,replay=fixed if arm=="E" else None)
                if arm=="B":
                    fixed=row["evidence"]
                row.update(key=key, source=snap.source, live=live and arm in ("D","E"))
                print(json.dumps(row,ensure_ascii=False),file=f,flush=True)
                print(key[:8],arm,row["stats"].get("rounds"),row.get("error") or row["stats"].get("error"),
                      (row.get("report",{}).get("investigation") or {}).get("mechanisms"),flush=True)


if __name__=="__main__":
    if sys.argv[1:] != ["--child"] or sys.platform!="linux":
        raise SystemExit("lab child only")
    packet=json.load(sys.stdin)
    snap=Snapshot.model_validate(packet["snapshot"])
    print(json.dumps(investigate(snap,"session/"+packet["arm"],packet["arm"],live=True,replay=packet["replay"])))
