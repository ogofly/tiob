#!/bin/sh
# P1b gate: M1 core/e2e/diff/fuzz plus limits and memory accounting acceptance tests.
set -eu
cd "$(dirname "$0")/.."
scripts/verify-m1.sh
python3 tests/limits/limits_broker.py --bin ./tio
echo "ok: verify-p1b"
