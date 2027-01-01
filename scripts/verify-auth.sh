#!/bin/sh
# P4 gate: username/password auth (PBKDF2-SHA256 hashes), anonymous switch, topic ACLs,
# session ownership across persistence restart.
set -eu
cd "$(dirname "$0")/.."
python3 tests/auth/auth_acl_broker.py --bin ./tio "$@"
