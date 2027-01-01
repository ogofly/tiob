#!/bin/sh
# P2 external baseline: Eclipse paho.mqtt.testing client_test.py (3.1.1) at a pinned commit.
set -eu
cd "$(dirname "$0")/.."
python3 tests/upstream/run_paho_testing.py --bin ./tio "$@"
