#!/usr/bin/env bash
set -euo pipefail

cd /home/nan/alpha-data-local
mkdir -p output/logs
export PYTHONPATH=src

PYTHON_BIN="${PYTHON_BIN:-/home/nan/.miniconda/bin/python}"
exec "$PYTHON_BIN" scripts/sync_tushare_incremental.py "$@"
