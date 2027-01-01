#!/bin/sh
# Persistence soak: concurrent QoS1 publishers + persistent subscriber under repeated
# SIGKILL/restart cycles; every PUBACKed payload must eventually be delivered.
set -eu
cd "$(dirname "$0")/.."
python3 tests/soak/persistent_soak.py --bin ./tio "$@"
