#!/bin/sh
# Hardening gate: early fixed-header rejection, half-open CONNECT timeout,
# metrics HTTP idle timeout, PBKDF2 auth-flood isolation.
set -eu
cd "$(dirname "$0")/.."
python3 tests/hardening/hardening_broker.py --bin ./tio "$@"
