#!/bin/sh
# P5a gate: config file, listen address, env precedence, closing timeout, SIGTERM exit 0.
set -eu
cd "$(dirname "$0")/.."
python3 tests/ops/ops_broker.py --bin ./tio "$@"
