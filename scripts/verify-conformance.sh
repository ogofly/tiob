#!/bin/sh
# Conformance gate: build ./tio, run the clean-room OASIS 3.1.1 suite, and
# calibrate the same suite against Mosquitto when available (deviations allowed).
set -eu
cd "$(dirname "$0")/.."
TMPDIR_RUN=$(mktemp -d "${TMPDIR:-/tmp}/tio-conformance.XXXXXX")
cleanup() {
    rm -rf "$TMPDIR_RUN"
}
trap cleanup EXIT INT TERM
blood build
python3 tests/conformance/run.py --bin ./tio --json-out "$TMPDIR_RUN/tio.json"
if command -v mosquitto >/dev/null 2>&1; then
    python3 tests/conformance/run.py --mosquitto --json-out "$TMPDIR_RUN/mosquitto.json"
else
    echo "mosquitto not found; skipping --mosquitto calibration"
fi
echo "ok: verify-conformance"
