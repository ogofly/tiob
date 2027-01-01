#!/bin/sh
# P1e gate: P1d gate plus QoS 2 (inbound + outbound) acceptance tests.
set -eu
cd "$(dirname "$0")/.."
scripts/verify-p1d.sh
python3 tests/qos2/qos2_broker.py --bin ./tio
echo "ok: verify-p1e"
