#!/bin/sh
# The protocol core (packet/topic/broker) must stay pure: bytes and time in, bytes and decisions out.
# No capabilities (`needs { ... }`), no sockets, files, clocks, random or env access.
set -eu
cd "$(dirname "$0")/.."
bad=0
for f in packet.blood topic.blood broker.blood; do
    if grep -nE 'needs[[:space:]]*\{|std\.sys\.(Net|Fs|Clock|Random|Poll|Env|Stdio|Process)|std\.time\.|std\.os\.|std\.rand\.' "$f"; then
        echo "core purity check failed: $f" >&2
        bad=1
    fi
done
if [ "$bad" -eq 0 ]; then
    echo "ok: core is pure (no capabilities, IO, clock or random)"
fi
exit "$bad"
