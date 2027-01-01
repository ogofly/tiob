#!/bin/sh
# Single entry point for the full verification pipeline.
set -eu
cd "$(dirname "$0")/.."
scripts/verify-p1f.sh
scripts/verify-persistence.sh
scripts/verify-auth.sh
scripts/verify-ops.sh
scripts/verify-obs.sh
scripts/verify-hardening.sh
scripts/verify-difffuzz.sh --cases 8 --seed 1
scripts/verify-soak-persistent.sh --rounds 2 --interval 1.0
scripts/verify-scale.sh --conns 1000 --fanout 10 --soak-seconds 20
scripts/verify-conformance.sh
scripts/mutant-check.sh
scripts/verify-clients.sh
scripts/verify-chaos.sh
scripts/verify-leak.sh
scripts/verify-upstream.sh
echo "ok: verify-all"
