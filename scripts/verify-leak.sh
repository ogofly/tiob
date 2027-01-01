#!/bin/sh
# P2 resource gate: FDs return to baseline, RSS stays bounded, broker stays healthy.
set -eu
cd "$(dirname "$0")/.."
python3 tests/leak/leak_check.py --bin ./tio "$@"
