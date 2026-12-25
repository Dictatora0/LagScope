#!/bin/sh
# Children are stopped by the owner on exit. Never stop another active run.
set -eu
for d in .rca/pg-rca.*; do
    if [ -d "$d" ]; then
        echo "Check owner of temporary directory $d (left untouched)"
        exit 1
    fi
done
echo 'No temporary incident clusters remain.'
