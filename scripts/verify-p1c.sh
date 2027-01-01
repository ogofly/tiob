#!/bin/sh
# P1c gate: P1b gate plus QoS 1 outbound/delivery acceptance tests.
set -eu
cd "$(dirname "$0")/.."
scripts/verify-p1b.sh
python3 tests/qos1/qos1_broker.py --bin ./tio
echo "ok: verify-p1c"
