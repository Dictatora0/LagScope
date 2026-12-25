#!/bin/sh
set -eu
umask 077
root="$PWD/.rca/db"
data="$root/data"
case "${1:-up}" in
 up)
    mkdir -p "$root"
    chmod 700 "$root"
    if [ ! -e "$data/PG_VERSION" ]; then
        initdb -D "$data" -U rca -A trust --locale=C -E UTF8
    fi
    if [ -e "$data/postmaster.pid" ]; then
        pg_isready -h "$root" -U rca -d postgres -p 57431
    else
        pg_ctl -D "$data" -l "$root/server.log" -o "-k '$root' -p 57431 -c listen_addresses='' -c max_connections=140" -w start
    fi
    "${PYTHON:-.rca/venv/bin/python}" -c 'from lagscope.store import Store; Store().migrate()'
    ;;
 down)
    if [ -e "$data/PG_VERSION" ] && pg_ctl -D "$data" status >/dev/null; then
        pg_ctl -D "$data" -m fast -w stop
    fi
    ;;
 *) exit 2 ;;
esac
