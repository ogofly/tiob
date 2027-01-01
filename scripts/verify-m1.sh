#!/bin/sh
# M1 / P1a gate: core checks, build, live e2e, Mosquitto differential and mutation fuzz.
set -eu
cd "$(dirname "$0")/.."

scripts/verify-core.sh
blood build

TMP=$(mktemp -d)
PORT=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1", 0)); print(s.getsockname()[1]); s.close()')
BROKER_PID=""
cleanup() {
    if [ -n "$BROKER_PID" ]; then
        kill "$BROKER_PID" 2>/dev/null || true
        wait "$BROKER_PID" 2>/dev/null || true
        BROKER_PID=""
    fi
    rm -rf "$TMP"
}
trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

PORT="$PORT" ./tio >"$TMP/broker.log" 2>&1 &
BROKER_PID=$!

if ! python3 - "$PORT" <<'PY'
import socket, sys, time
port = int(sys.argv[1])
end = time.time() + 5.0
while time.time() < end:
    try:
        s = socket.create_connection(("127.0.0.1", port), timeout=0.2)
        s.close()
        raise SystemExit(0)
    except OSError:
        time.sleep(0.05)
raise SystemExit(1)
PY
then
    echo "FAIL: broker did not start listening on 127.0.0.1:$PORT" >&2
    cat "$TMP/broker.log" >&2 || true
    exit 1
fi

PORT="$PORT" scripts/e2e.sh
python3 tests/diff/diff_broker.py --bin ./tio
python3 tests/fuzz/fuzz_broker.py --bin ./tio --seconds "${FUZZ_SECONDS:-60}" --seed "${FUZZ_SEED:-1}"

echo "ok: verify-m1"
