#!/bin/sh
# Run from the repository root, even when invoked from another directory.
set -eu
cd "$(dirname "$0")"
python=python3
if [ -x .venv/bin/python ]; then
    python=.venv/bin/python
fi
if ! "$python" -c 'import duckdb' 2>/dev/null; then
    printf 'check.sh: duckdb==2.0.1 must be importable by %s\n' "$python" >&2
    exit 1
fi
"$python" -m unittest discover
"$python" -m compileall -q labwatch tests
printf 'OK\n'
