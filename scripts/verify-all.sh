#!/bin/sh
# Single entry point for the current verification gates.
set -eu
cd "$(dirname "$0")/.."
scripts/verify-p1c.sh
echo "ok: verify-all"
