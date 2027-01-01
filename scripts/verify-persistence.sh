#!/bin/sh
# P3 durability gate: restart persistence, SIGKILL zero-loss, expiry across restart,
# torn journal tail recovery, corrupt snapshot rejection, graceful compaction.
set -eu
cd "$(dirname "$0")/.."
python3 tests/persistence/persistence_broker.py --bin ./tio "$@"
