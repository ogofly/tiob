#!/bin/sh
# P2 smoke benchmark (connect rate, QoS 1 throughput, RSS); recorded in docs/perf-baseline.md.
set -eu
cd "$(dirname "$0")/.."
python3 tests/bench/smoke_bench.py --bin ./tio "$@"
