#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")"
PYTHON="${PYTHON:-python3}"

echo "== compileall =="
"$PYTHON" -m compileall -q crd_conversion_validator tests run_validator.py examples

echo "== unittest =="
"$PYTHON" -m unittest discover -s tests -p 'test_*.py' -v

echo "== acceptance =="
"$PYTHON" run_validator.py acceptance --artifacts-dir artifacts
