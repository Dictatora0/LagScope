#!/bin/sh
# No source-tree LagScope package or existing database in the staging directory.
set -eu
umask 077
root="$PWD"
mkdir -p .rca
stage=$(mktemp -d "$root/.rca/wheel.XXXXXX")
cleanup_stage() {
    if [ -f "$stage/.rca/db/data/postmaster.pid" ]; then
        (cd "$stage" && sh experiments/db.sh down) || return 1
    fi
    rm -rf "$stage"
}
trap cleanup_stage EXIT
trap 'exit 130' INT TERM
unset PYTHONPATH VIRTUAL_ENV LAGSCOPE_DB_DIR RCA_SCHEMA

locked_poetry() {
    if [ -n "${POETRY:-}" ]; then
        "$POETRY" "$@"
    else
        uv tool run --python 3.12 --from poetry==1.8.5 --with poetry-plugin-export==1.8.0 poetry "$@"
    fi
}

locked_poetry check --lock
locked_poetry export --without-hashes -o "$stage/runtime.txt"
locked_poetry build -f wheel --output "$stage/dist"
uv venv --python 3.12 "$stage/venv"
# psutil is used by the experiment harness only.
uv pip install --python "$stage/venv/bin/python" -r "$stage/runtime.txt" "$stage"/dist/*.whl psutil==7.2.2
uv pip check --python "$stage/venv/bin/python"

mkdir -p "$stage/experiments/bench" "$stage/home" "$root/.rca/runs/integration"
cp Makefile "$stage/"
cp experiments/__init__.py experiments/db.sh "$stage/experiments/"
cp experiments/bench/__init__.py experiments/bench/db.py experiments/bench/demo.py "$stage/experiments/bench/"
(
    cd "$stage"
    export HOME="$stage/home"
    make demo-ingest PYTHON="$stage/venv/bin/python"
    "$stage/venv/bin/python" -c 'import json, pathlib
assert json.loads(pathlib.Path(".rca/runs/integration/demo.json").read_text())["package"] == "installed"'
    if [ "${RCA_WHEEL_FULL:-0}" = 1 ]; then
        mkdir experiments/bench/rca
        cp "$root/experiments/bench/rca/__init__.py" "$root/experiments/bench/rca/demo.py" experiments/bench/rca/
        for index in 00 01 02; do
            folder="experiments/results/captures/run-$index"
            mkdir -p "$folder"
            cp "$root/$folder/alert.json" "$root/$folder/snapshot.json" "$root/$folder/release.json" "$folder/"
        done
        "$stage/venv/bin/python" -m experiments.bench.rca.demo
        "$stage/venv/bin/lagscope" collect --help
        "$stage/venv/bin/python" -c 'from pathlib import Path
from lagscope.collector import Config
from lagscope.telemetry import Snapshot
from lagscope.worker import run_child
from lagscope.store import SQL
snap = Snapshot.model_validate_json(Path("experiments/results/captures/run-00/snapshot.json").read_bytes())
report = run_child(snap,"wheel/1",variant="R4")["report"]
assert report["version"] == "r4" and report["investigation"]["mechanisms"] == ["row_lock"]
assert (SQL.parent/"recovery.html").is_file()
print("Installed R4: collector, tree child, SQL and recovery template OK")'
    else
        cp .rca/runs/integration/demo.json "$root/.rca/runs/integration/wheel.json"
    fi
)
