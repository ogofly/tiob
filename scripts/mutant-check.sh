#!/bin/sh
# Mutation spot-check: inject single-point faults into a temp copy of the broker
# sources, build each mutant, and require the matching conformance test to fail.
set -eu
cd "$(dirname "$0")/.."
exec python3 tests/conformance/mutants.py "$@"
