#!/bin/sh
# P6 scale/soak gate: concurrent connections, fan-out, reconnect churn, FD/RSS bounds.
# Defaults are a smoke profile; full run example:
#   python3 tests/soak/scale_soak.py --bin ./tio --conns 10000 --fanout 10 --soak-seconds 60
set -eu
cd "$(dirname "$0")/.."
python3 tests/soak/scale_soak.py --bin ./tio "$@"
