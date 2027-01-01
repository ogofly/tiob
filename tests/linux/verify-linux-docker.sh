#!/bin/sh
# Validate Blood build + all unit tests + live e2e on real Linux (inside Docker).
# Uses the host's CPU architecture (linux/arm64 on Apple Silicon, linux/amd64 on x86_64).
# Requires: docker, network access (apt + Blood toolchain download).
set -eu
cd "$(dirname "$0")/../.."
ARCH=$(uname -m)
case "$ARCH" in
    arm64|aarch64) PLATFORM=linux/arm64 ;;
    x86_64|amd64) PLATFORM=linux/amd64 ;;
    *) echo "unsupported host arch: $ARCH" >&2; exit 2 ;;
esac
docker run --rm --platform "$PLATFORM" -v "$PWD:/src:ro" ubuntu:24.04 sh -c '
set -eu
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq curl ca-certificates clang lld python3 mosquitto-clients >/dev/null
curl -fsSL https://blood-lang.org/install.sh | sh >/dev/null
export PATH="$HOME/.blood/bin:$PATH"
echo "linux: $(uname -srm)"
blood --version
cp -r /src /work
cd /work
blood check
blood test
blood build
PORT=18883 ./tio >/tmp/tio.log 2>&1 &
TP=$!
trap "kill $TP 2>/dev/null || true" EXIT
sleep 0.6
PORT=18883 scripts/e2e.sh
kill $TP 2>/dev/null || true
trap - EXIT
echo "ok: linux docker validation (build + blood test + e2e)"
'
