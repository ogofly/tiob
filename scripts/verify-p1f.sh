#!/bin/sh
# P1f gate: P1e gate plus fairness, backpressure and retained pacing acceptance tests.
set -eu
cd "$(dirname "$0")/.."
scripts/verify-p1e.sh
python3 tests/fairness/fairness_broker.py --bin ./tio
echo "ok: verify-p1f"
