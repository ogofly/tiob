#!/bin/sh
# Random differential fuzzing against Mosquitto 2.1.2 (flow/mutate/connect).
set -eu
cd "$(dirname "$0")/.."
python3 tests/diff/diff_fuzz.py --bin ./tio "$@"
