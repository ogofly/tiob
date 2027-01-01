#!/bin/sh
# P5b gate: structured logfmt logs and Prometheus metrics endpoint.
set -eu
cd "$(dirname "$0")/.."
python3 tests/obs/obs_broker.py --bin ./tio "$@"
