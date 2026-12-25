#!/bin/sh
set -eu
umask 077
docker info --format '{{.ServerVersion}}' >/dev/null
mkdir -p .rca
RCA_RECORDINGS=$(mktemp -d "$PWD/.rca/recordings.XXXXXXXX")
export RCA_RECORDINGS RCA_INJECT=1
project="lagscope_$(basename "$RCA_RECORDINGS" | tr '[:upper:].' '[:lower:]_')"
lab_compose() {
    docker compose -p "$project" -f experiments/lab/compose.yaml "$@"
}
trap 'lab_compose down -v --timeout 10' EXIT
trap 'exit 130' INT TERM
lab_compose up --build --exit-code-from recorder --abort-on-container-exit
test -s "$RCA_RECORDINGS/recovered.json"
echo "Recording directory: $RCA_RECORDINGS"
"${PYTHON:-.rca/venv/bin/python}" -m experiments.bench.eval --root "$RCA_RECORDINGS" --out "$RCA_RECORDINGS/results"
