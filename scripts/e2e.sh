#!/bin/sh
# End-to-end check with real Mosquitto clients.
# Start the broker first:  PORT=18883 ./tio &
# Then run:                PORT=18883 scripts/e2e.sh
set -u
H=${HOST:-127.0.0.1}
P=${PORT:-18883}
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
fail=0
check() { if [ "$1" = "$2" ]; then echo "ok: $3"; else echo "FAIL: $3 (got [$1], want [$2])"; fail=1; fi; }
pub() { mosquitto_pub -h "$H" -p "$P" "$@"; }
sub() { mosquitto_sub -h "$H" -p "$P" "$@"; }
msg() { grep -v -E '^(Timed out)$' "$1"; }

# Starts a background subscriber and gives it a moment to connect and subscribe.
start_sub() {
    OUT=$1
    shift
    sub "$@" > "$OUT" 2>&1 &
    SUB=$!
    sleep 0.6
}

# 1. basic subscribe/publish with a wildcard
start_sub "$TMP/sub1.out" -t 'a/+/c' -C 1 -W 5 -v
pub -t 'a/b/c' -m hi
wait $SUB
check "$(msg "$TMP/sub1.out")" "a/b/c hi" "wildcard subscribe/publish"

# 2. non-matching topic not delivered, matching delivered
start_sub "$TMP/sub2.out" -t 'a/+/c' -C 1 -W 2 -v
pub -t 'a/b/d' -m no
sleep 0.2
pub -t 'a/x/c' -m yes
wait $SUB
check "$(msg "$TMP/sub2.out")" "a/x/c yes" "only matching topic delivered"

# 3. retained message replay and clear
pub -r -t 'r/1' -m keep
sleep 0.2
OUT=$(sub -t 'r/#' -C 1 -W 3 -v)
check "$OUT" "r/1 keep" "retained message replayed"
pub -r -n -t 'r/1'
sleep 0.2
OUT=$(sub -t 'r/#' -C 1 -W 1 -v 2>/dev/null)
check "$OUT" "" "retained message cleared"

# 4. QoS 1 publish accepted
pub -q 1 -t 'q/1' -m q1 && echo "ok: qos1 publish" || { echo "FAIL: qos1 publish"; fail=1; }

# 5. QoS 2 subscription downgraded to QoS 0
start_sub "$TMP/sub3.out" -q 2 -t 'q2/#' -C 1 -W 5 -v
pub -t 'q2/x' -m two
wait $SUB
check "$(msg "$TMP/sub3.out")" "q2/x two" "qos2 subscription downgraded to qos0"

# 6. will published when the client closes without DISCONNECT
start_sub "$TMP/sub4.out" -t 'w/#' -C 1 -W 5 -v
WATCH=$!
python3 - "$H" "$P" <<'PY'
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
s = socket.create_connection((host, port))
body = b"\x00\x04MQTT\x04\x06\x00\x3c" + b"\x00\x02v1" + b"\x00\x03w/x\x00\x03bye"
s.sendall(bytes([0x10, len(body)]) + body)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.close()  # abrupt close, no DISCONNECT
PY
wait $WATCH
check "$(msg "$TMP/sub4.out")" "w/x bye" "will on abnormal disconnect"

# 7. no will after a clean DISCONNECT
start_sub "$TMP/sub5.out" -t 'w/#' -C 1 -W 2 -v
WATCH=$!
python3 - "$H" "$P" <<'PY'
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
s = socket.create_connection((host, port))
body = b"\x00\x04MQTT\x04\x06\x00\x3c" + b"\x00\x02v2" + b"\x00\x03w/y\x00\x04nope"
s.sendall(bytes([0x10, len(body)]) + body)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(b"\xe0\x00")
s.close()
PY
wait $WATCH
check "$(msg "$TMP/sub5.out")" "" "no will after clean disconnect"

# 8. duplicate client id closes the old connection
python3 - "$H" "$P" <<'PY'
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
def conn(cid):
    s = socket.create_connection((host, port))
    body = b"\x00\x04MQTT\x04\x02\x00\x3c" + len(cid).to_bytes(2, "big") + cid
    s.sendall(bytes([0x10, len(body)]) + body)
    return s
old = conn(b"dupid")
assert old.recv(4) == b"\x20\x02\x00\x00"
new = conn(b"dupid")
assert new.recv(4) == b"\x20\x02\x00\x00"
old.settimeout(2)
try:
    data = old.recv(1)
except Exception as e:
    print("FAIL: duplicate client id: old socket not closed:", e); raise SystemExit(1)
if data != b"":
    print("FAIL: duplicate client id: old socket got", data); raise SystemExit(1)
new.close()
old.close()
print("ok: duplicate client id closes old connection")
PY
[ $? -eq 0 ] || fail=1

# 9. keepalive ping (k=5): client stays subscribed across pings, then gets a message
start_sub "$TMP/sub6.out" -k 5 -t 'ping/#' -C 1 -W 12 -v
sleep 7
pub -t 'ping/x' -m alive
wait $SUB
check "$(msg "$TMP/sub6.out")" "ping/x alive" "ping keeps session alive"

# 10. `#` does not match `$`-prefixed topics; an explicit `$SYS/#` subscription does
start_sub "$TMP/sub7.out" -t '#' -C 1 -W 2 -v
WATCH=$!
pub -t '$SYS/probe' -m s
wait $WATCH
check "$(msg "$TMP/sub7.out")" "" "# does not match dollar topics"
start_sub "$TMP/sub8.out" -t '$SYS/#' -C 1 -W 5 -v
pub -t '$SYS/probe' -m s
wait $SUB
check "$(msg "$TMP/sub8.out")" '$SYS/probe s' "explicit dollar subscription matches"

echo "fail=$fail"
exit $fail
