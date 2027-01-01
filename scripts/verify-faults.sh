#!/bin/sh
# Persistence fault injection gate: journal write/fsync EIO/ENOSPC and snapshot rename
# failure must withhold PUBACK / exit non-zero without losing previously acked state.
# On Linux runs directly; on macOS runs inside an Ubuntu 24.04 Docker container.
set -eu
cd "$(dirname "$0")/.."
if [ "$(uname -s)" = "Linux" ]; then
    python3 tests/faults/fs_faults.py --bin ./tio "$@"
    exit $?
fi
ARCH=$(uname -m)
case "$ARCH" in
    arm64|aarch64) PLATFORM=linux/arm64 ;;
    *) PLATFORM=linux/amd64 ;;
esac
docker run --rm --platform "$PLATFORM" -v "$PWD:/src:ro" ubuntu:24.04 sh -c '
set -eu
export DEBIAN_FRONTEND=noninteractive
apt-get update -qq
apt-get install -y -qq gcc libc6-dev clang lld python3 curl ca-certificates >/dev/null
curl -fsSL https://blood-lang.org/install.sh | sh >/dev/null
export PATH="$HOME/.blood/bin:$PATH"
cp -r /src /work
cd /work
blood build >/dev/null
python3 tests/faults/fs_faults.py --bin ./tio
'
