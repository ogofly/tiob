#!/bin/sh
# P2 chaos: Toxiproxy 1-byte slicer (raw + full e2e), slow consumer cap, RST before PUBACK.
set -eu
cd "$(dirname "$0")/.."
python3 tests/chaos/chaos_broker.py --bin ./tio "$@"
