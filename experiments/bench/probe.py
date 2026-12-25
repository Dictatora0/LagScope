"""Independent two-case dev experiment. No scoring labels or controller in the child payload."""
import json
import os
import signal
import subprocess
import sys
from pathlib import Path

from lagscope.agent import Transport, investigate
from experiments.bench.freeze import ROOT
from experiments.bench.lab_model import BASE, MODEL, RUN, check_gpu, interrupted, serve, stage
from experiments.bench.remote import unique_run
from lagscope.events import digest
from lagscope.recheck import RecheckSession
from lagscope.telemetry import Session, Snapshot


def attempt(snap: Snapshot, supplementary: bool, first_empty: bool) -> dict:
    def read(name: str) -> list[dict]:
        nonlocal first_empty
        if name == "members" and first_empty:
            first_empty = False
            return []
        return snap.read(name)

    session_type = RecheckSession if supplementary else Session
    s = session_type(snap, "dev/1", read=read, seconds=85)
    try:
        transport = Transport(s.deadline, live=True)
        report, _ = investigate(s, transport, "C-no-recheck")
        return {"trace": [e.model_dump(mode="json") for e in s.trace],
                "report": report.model_dump(mode="json"), "rounds": transport.rounds,
                "input_tokens": transport.inputs, "output_tokens": transport.outputs,
                "finish_reasons": transport.finish_reasons}
    finally:
        s.close()


def main(source: Path):
    if (sys.platform != "linux" or BASE != Path(__file__).resolve().parents[2]
            or Path(sys.prefix).resolve() != (BASE / ".venv").resolve()):
        raise RuntimeError("requires project Linux venv")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupted)
    out = unique_run(BASE / "probes")
    info = check_gpu()
    private = RUN / "model"
    key = stage(source, private)
    snapshots = (ROOT / "dev.jsonl").read_text().splitlines()
    labels = (ROOT / "dev-truth.jsonl").read_text().splitlines()
    with serve(out, private, key) as (port, version, details):
        info.update(model=MODEL, digest=key, details=details, version=version, reasoning_effort="none")
        (out/"model.json").write_text(json.dumps(info, indent=2))
        env = dict(HOME=str(out), TMPDIR=str(RUN/"tmp"), PYTHONUTF8="1",
                   LITELLM_LOCAL_MODEL_COST_MAP="True", RCA_MODEL=MODEL, RCA_API_KEY="lab",
                   RCA_BASE_URL=f"http://127.0.0.1:{port}/v1", RCA_REASONING_EFFORT="none")
        with (out/"observations.jsonl").open("x") as log:
            for line, label_line in zip(snapshots, labels, strict=True):
                label = json.loads(label_line)
                if label["family"] not in {"delayed", "missing"}:
                    continue
                if label["key"] != digest(json.loads(line)):
                    raise ValueError("unexpected observation")
                for flag in (False, True):
                    payload = json.dumps([json.loads(line), flag, label["first_empty"]])
                    child = subprocess.run([sys.executable, "-m", "experiments.bench.probe", "--child"],
                                           input=payload, text=True, capture_output=True, env=env, timeout=95)
                    result = json.loads(child.stdout) if not child.returncode else {"error": "child_exit"}
                    result.update(snapshot=label["key"], family=label["family"], supplementary=flag)
                    print(json.dumps(result, ensure_ascii=False), file=log, flush=True)
    (out/"done.txt").write_text("done\n")


if __name__ == "__main__":
    if sys.argv[1:] == ["--child"]:
        snapshot, enabled, empty = json.load(sys.stdin)
        snap = Snapshot.model_validate(snapshot)
        if snap.source != "synthetic" or sys.platform != "linux":
            raise ValueError("only synthetic lab fixtures")
        print(json.dumps(attempt(snap, enabled, empty)))
    else:
        main(Path(sys.argv[1]))
