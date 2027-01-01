#!/bin/sh
# P1d gate: P1c gate plus persistent session acceptance tests.
set -eu
cd "$(dirname "$0")/.."
scripts/verify-p1c.sh
python3 tests/sessions/sessions_broker.py --bin ./tio
echo "ok: verify-p1d"
