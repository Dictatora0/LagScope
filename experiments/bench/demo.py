"""Verify the installed LagScope CLI against a fresh PostgreSQL schema."""
import json
import os
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from lagscope.demo import render
from experiments.bench.db import counts, isolated


def run() -> dict:
    executable = Path(sys.executable).with_name("lagscope")
    if not executable.is_file():
        raise RuntimeError("Install this checkout with the LagScope CLI first")
    root = Path.cwd()
    with isolated() as store, TemporaryDirectory() as folder:
        # Use the installed package from outside the checkout, without user
        # configuration, credentials, model endpoints or inherited PYTHONPATH.
        env = dict(PATH=os.environ["PATH"], HOME=folder, PYTHONUTF8="1",
                   LITELLM_LOCAL_MODEL_COST_MAP="True", ENABLE_TELEMETRY="false",
                   RCA_SCHEMA=os.environ["RCA_SCHEMA"], LAGSCOPE_DB_DIR=store._options()["host"])

        def cli(*args: str) -> str:
            print("lagscope", *args, flush=True)
            return subprocess.run([str(executable), *args], env=env, cwd=folder,
                                  check=True, text=True, stdout=subprocess.PIPE, timeout=90).stdout

        module = subprocess.check_output(
            [sys.executable, "-c", "from lagscope.demo import EXAMPLES; print(EXAMPLES)"],
            env=env, cwd=folder, text=True, timeout=20)
        fixtures = Path(module.strip())
        for filename in ("observations.json", "alertmanager.json"):
            (Path(folder) / filename).write_bytes((fixtures / filename).read_bytes())
        cli("import", "observations.json")
        receipts = json.loads(cli("pull", "--file",
                                  "alertmanager.json"))
        assert len(receipts) == 3 and len({r["job_id"] for r in receipts}) == 1
        job_id = receipts[0]["job_id"]
        assert counts(store)["backlog"] == 1
        print("queued", job_id, "deliveries", len(receipts), "events", counts(store)["events"])
        cli("worker", "--once", "--policy", "hybrid")
        job = json.loads(cli("show", job_id))
        db = counts(store)
        assert db == dict(deliveries=3, events=2, incidents=1, jobs=1, executions=1, backlog=0, reports=1)
        assert job["state"] == "succeeded" and job["report"]["state"] == "confirmed"
        stats = job["attempts"][0]["stats"]
        assert stats["model"] == "deterministic-v1" and stats["added_refs"] == 2
        assert job["report"]["facts"]["lag"] == 150
        assert set(job["report"]["refs"]) == {e["id"] for e in job["evidence"]}
        render(job)
        print("Database", db)
        print("LagScope", stats["route"], stats["feedback"], stats["model"])
        return dict(counts=db, job=job, receipts=receipts,
                    package="checkout" if fixtures.is_relative_to(root / "lagscope") else "installed")


if __name__ == "__main__":
    output = Path(".rca/runs/integration")
    output.mkdir(parents=True, exist_ok=True)
    (output / "demo.json").write_text(json.dumps(run(), ensure_ascii=False, indent=2) + "\n")
