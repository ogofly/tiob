#!/bin/sh
# Core gate: purity check, type check, unit/property tests and lint.
set -eu
cd "$(dirname "$0")/.."
scripts/check-core.sh
blood check
blood test
blood lint
echo "ok: verify-core"
