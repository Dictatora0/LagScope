#!/bin/sh
# Only this invocation owns the temporary cluster and unix socket.
set -eu
umask 077
root="$PWD"
mkdir -p .rca
stage=$(mktemp -d "$root/.rca/pg-rca.XXXXXX")
export PYTHON="${PYTHON:-$root/.rca/venv/bin/python}" HOME="$stage/home"
export LAGSCOPE_DB_DIR="$stage/.rca/db" ENABLE_TELEMETRY=false
unset RCA_SCHEMA RCA_MODEL RCA_API_KEY RCA_BASE_URL
mkdir "$HOME"
cleanup() {
    (cd "$stage" && sh "$root/experiments/db.sh" down) || return 1
    rm -rf "$stage"
}
trap cleanup EXIT
trap 'exit 130' INT TERM
(cd "$stage" && PYTHONPATH="$root" sh "$root/experiments/db.sh" up)
"$PYTHON" -m "$@"
