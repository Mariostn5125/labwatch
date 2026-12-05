#!/bin/sh
# Run from the repository root, even when invoked from another directory.
set -eu
cd "$(dirname "$0")"
python3 -m unittest discover
python3 -m compileall -q labwatch tests
