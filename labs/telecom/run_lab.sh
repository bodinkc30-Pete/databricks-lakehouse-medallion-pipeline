#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
out="${1:?provide a new output directory}"
export PYTHONDONTWRITEBYTECODE=1
python3 -m unittest -v
python3 demo.py "$out"
