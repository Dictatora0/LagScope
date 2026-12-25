"""Run one lab experiment against an isolated copy of an installed public model."""
import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import socket
import subprocess
import sys
import time
from contextlib import contextmanager
from pathlib import Path
from urllib.request import ProxyHandler, build_opener

from tenacity import retry, stop_after_delay, wait_fixed

from experiments.bench.remote import preflight, unique_run

MODEL = "qwen3.5:9b"
MANIFEST = Path("manifests/registry.ollama.ai/library/qwen3.5/9b")
BASE = Path.cwd()
RUN = BASE / ".run"


def stage(source: Path, dest: Path) -> str:
    # Resolve only the named model, never scan or write the shared cache.
    content = (source / MANIFEST).read_bytes()
    manifest = json.loads(content)
    files = [manifest["config"], *manifest["layers"]]
    if not files or not 0 < sum(f["size"] for f in files) < 12 * 1024**3:
        raise ValueError("unexpected model size")
    (dest / "blobs").mkdir(parents=True, exist_ok=True)
    for entry in files:
        key = entry["digest"]
        if not re.fullmatch("sha256:[0-9a-f]{64}", key):
            raise ValueError("invalid model digest")
        name = Path("blobs") / key.replace(":", "-")
        target = dest / name
        if not target.exists():
            original = source / name
            if original.is_symlink() or original.stat().st_size != entry["size"]:
                raise ValueError("unexpected model file")
            tmp = target.with_suffix(".part")
            shutil.copyfile(original, tmp)
            with tmp.open("rb") as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != key[7:]:
                    raise ValueError("model checksum mismatch")
            tmp.rename(target)
        if target.stat().st_size != entry["size"]:
            raise ValueError("incomplete model copy")
    output = dest / MANIFEST
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_bytes(content)
    return hashlib.sha256(content).hexdigest()


def check_gpu() -> dict:
    info = preflight()
    if not info.get("gpu"):
        raise RuntimeError("no GPU found")
    index, name, free, total, load = (s.strip() for s in info["gpu"][0].split(","))
    if index != "0" or int(free.split()[0]) < 30000 or int(load.split()[0]) > 15:
        raise RuntimeError("GPU busy, skipping experiment")
    return info


@retry(stop=stop_after_delay(20), wait=wait_fixed(.5), reraise=True)
def ready(port: int, digest: str):
    local = build_opener(ProxyHandler({}))
    with local.open(f"http://127.0.0.1:{port}/api/tags", timeout=2) as reply:
        model = next(m for m in json.load(reply)["models"] if m["name"] == MODEL)
        if model["digest"] != digest:
            raise RuntimeError("unexpected model")
    with local.open(f"http://127.0.0.1:{port}/api/version", timeout=2) as reply:
        return json.load(reply)["version"], model["details"]


@contextmanager
def serve(logdir: Path, models: Path, digest: str):
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    env = dict(PATH=os.environ["PATH"], HOME=str(RUN/"home"), TMPDIR=str(RUN/"tmp"),
               XDG_CACHE_HOME=str(RUN/"cache"), CUDA_VISIBLE_DEVICES="0",
               OLLAMA_HOST=f"127.0.0.1:{port}", OLLAMA_MODELS=str(models),
               OLLAMA_NO_CLOUD="1", OLLAMA_CONTEXT_LENGTH="16384",
               OLLAMA_NUM_PARALLEL="1", OLLAMA_MAX_LOADED_MODELS="1",
               OLLAMA_KEEP_ALIVE="90s")
    with (logdir / "runner.log").open("xb") as log:
        proc = subprocess.Popen(["ollama", "serve"], env=env, start_new_session=True,
                                stdout=log, stderr=log)
        try:
            version, details = ready(port, digest)
            if proc.poll() is not None:
                raise RuntimeError("dedicated server failed")
            yield port, version, details
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(15)
                except subprocess.TimeoutExpired:
                    os.killpg(proc.pid, signal.SIGKILL)
                    proc.wait()
            print("dedicated server stopped", flush=True)


def interrupted(signum, frame):
    raise InterruptedError("lab job interrupted")


def run(models: Path, split: str, limit: int, hybrid: bool = False):
    if (sys.platform != "linux" or BASE != Path(__file__).resolve().parents[2]
            or Path(sys.prefix).resolve() != (BASE / ".venv").resolve()):
        raise RuntimeError("run from the dedicated Linux experiment with its own venv")
    os.umask(0o077)
    signal.signal(signal.SIGTERM, interrupted)
    for sub in ("tmp", "home", "cache"):
        (RUN/sub).mkdir(parents=True, exist_ok=True)
    logdir = unique_run(BASE/"controllers")
    print(logdir.name, flush=True)
    info = check_gpu()
    private = RUN/"model"
    digest = stage(models, private)
    print("model staged", digest, flush=True)
    check_gpu()
    with serve(logdir, private, digest) as (port, version, details):
        info.update(model=MODEL, digest=digest, details=details, version=version,
                    split=split, limit=limit, context=16384, parallelism=1, reasoning_effort="none")
        (logdir/"model.json").write_text(json.dumps(info, indent=2))
        env = dict(PATH=os.environ["PATH"], HOME=str(RUN/"home"), TMPDIR=str(RUN/"tmp"),
                   RCA_MODEL=MODEL, RCA_BASE_URL=f"http://127.0.0.1:{port}/v1", RCA_API_KEY="lab",
                   RCA_REASONING_EFFORT="none")
        cmd = [sys.executable, "-m", "experiments.bench.remote", "--split", split, "--limit", str(limit)]
        if hybrid:
            cmd.append("--hybrid")
        with subprocess.Popen(cmd, env=env) as child:
            try:
                return child.wait(timeout=limit * 310 + 40)
            finally:
                if child.poll() is None:
                    child.terminate()
                    child.wait(10)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--models", type=Path, required=True)
    parser.add_argument("--split", choices=("dev", "test"), default="dev")
    parser.add_argument("--limit", type=int, choices=range(1, 31), default=1)
    parser.add_argument("--hybrid", action="store_true")
    args = parser.parse_args()
    sys.exit(run(args.models, args.split, args.limit, args.hybrid))
