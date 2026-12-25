"""Experiment controller for a dedicated Linux lab directory. No execution on macOS."""
import argparse
import json
import os
import platform
import shutil
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit
from uuid import uuid4


def authorized_endpoint(value: str) -> bool:
    url = urlsplit(value)
    return (url.scheme == "http" and url.hostname in ("127.0.0.1", "::1")
            and url.port is not None and url.path.rstrip("/") == "/v1"
            and not (url.username or url.password or url.query or url.fragment))


def unique_run(root: Path) -> Path:
    run = root / (datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8])
    run.mkdir(mode=0o700, parents=True, exist_ok=False)
    return run


def preflight() -> dict:
    status = {"system": platform.system(), "arch": platform.machine(),
              "python": platform.python_version(), "free_bytes": shutil.disk_usage(".").free}
    if shutil.which("nvidia-smi"):
        gpu = subprocess.run(["nvidia-smi", "--query-gpu=index,name,memory.free,memory.total,utilization.gpu",
                              "--format=csv,noheader"], capture_output=True, text=True, timeout=10)
        status["gpu"] = gpu.stdout.splitlines() if gpu.returncode == 0 else None
    return status


def run(split: str, limit: int, probe: bool, hybrid: bool = False) -> int:
    if platform.system() != "Linux" or Path.cwd() != Path(__file__).resolve().parents[2]:
        raise RuntimeError("use the dedicated Linux experiment directory")
    os.umask(0o077)
    run_dir = unique_run(Path("runs")).resolve()
    print(run_dir.name, flush=True)
    (run_dir / "preflight.json").write_text(json.dumps(preflight(), indent=2))
    if probe:
        return 0
    if not authorized_endpoint(os.getenv("RCA_BASE_URL", "")) or not os.getenv("RCA_MODEL"):
        raise RuntimeError("an approved lab loopback endpoint and model are required")
    env = {key: os.environ[key] for key in ("RCA_MODEL", "RCA_BASE_URL", "RCA_API_KEY")}
    if os.environ.get("RCA_REASONING_EFFORT") == "none":
        env["RCA_REASONING_EFFORT"] = "none"
    env.update(HOME=str(run_dir), PYTHONUTF8="1", LITELLM_LOCAL_MODEL_COST_MAP="True",
               OPENBLAS_NUM_THREADS="1", OMP_NUM_THREADS="1", HF_HUB_OFFLINE="1")
    cmd = [sys.executable, "-m", "experiments.bench.eval", "--live", "--split", split,
           "--limit", str(limit), "--out", str(run_dir)]
    if hybrid:
        cmd.append("--hybrid")
    with (run_dir / "progress.log").open("x") as log:
        rc = subprocess.run(cmd, env=env, stdout=log, stderr=subprocess.STDOUT).returncode
    (run_dir / "finished.json").write_text(json.dumps({"code": rc, "split": split, "limit": limit}))
    return rc


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--split", choices=("dev", "test"), default="dev")
    parser.add_argument("--limit", type=int, choices=range(1, 31), default=1)
    parser.add_argument("--probe", action="store_true")
    parser.add_argument("--hybrid", action="store_true")
    args = parser.parse_args()
    sys.exit(run(args.split, args.limit, args.probe, args.hybrid))
