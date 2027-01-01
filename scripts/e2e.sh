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


# 11. keepalive 1.5x timeout: raw victim (keepalive=1 + will) is closed and its will arrives within 2s
python3 - "$H" "$P" <<'PY'
import socket, sys, time
host, port = sys.argv[1], int(sys.argv[2])
def field(b): return len(b).to_bytes(2, "big") + b
def pkt(k, b):
    out = b""
    n = len(b)
    while True:
        x = n % 128; n //= 128
        out += bytes([x | 128]) if n else bytes([x])
        if not n: break
    return bytes([k]) + out + b
def connect(cid, ka, flags=0x02, will=None):
    body = field(b"MQTT") + bytes([4, flags]) + ka.to_bytes(2, "big") + field(cid)
    if will is not None:
        body += field(will[0]) + field(will[1])
    return pkt(0x10, body)
def recv_pkt(s, timeout=2.0):
    s.settimeout(timeout)
    h = s.recv(1)
    if not h:
        return None
    rem = 0; mult = 1; rl = b""
    while True:
        b = s.recv(1)[0]
        rl += bytes([b])
        rem += (b & 127) * mult
        if not (b & 128): break
        mult *= 128
    body = b""
    while len(body) < rem:
        chunk = s.recv(rem - len(body))
        if not chunk: raise EOFError
        body += chunk
    return bytes([h[0]]) + rl + body
watch = socket.create_connection((host, port), timeout=2)
watch.sendall(connect(b"ka-watch", 0))
assert recv_pkt(watch) == b"\x20\x02\x00\x00"
watch.sendall(pkt(0x82, b"\x00\x01" + field(b"ka/#") + b"\x00"))
assert recv_pkt(watch) == b"\x90\x03\x00\x01\x00"
victim = socket.create_connection((host, port), timeout=2)
t0 = time.monotonic()
victim.sendall(connect(b"ka-victim", 1, flags=0x06, will=(b"ka/will", b"gone")))
assert recv_pkt(victim) == b"\x20\x02\x00\x00"
msg = recv_pkt(watch, timeout=2.0)
elapsed = time.monotonic() - t0
if msg is None or elapsed > 2.0:
    print(f"FAIL: keepalive timeout will (elapsed={elapsed:.3f}s, msg={msg!r})"); raise SystemExit(1)
if b"ka/will" not in msg or b"gone" not in msg:
    print(f"FAIL: keepalive timeout will payload: {msg!r}"); raise SystemExit(1)
victim.settimeout(1.0)
try:
    closed = victim.recv(1) == b""
except (ConnectionResetError, OSError):
    closed = True
if not closed:
    print("FAIL: keepalive timeout did not close victim"); raise SystemExit(1)
print("ok: keepalive 1.5x fires will and closes victim")
watch.close(); victim.close()
PY
[ $? -eq 0 ] || fail=1

# 12. keepalive=0 never times out
python3 - "$H" "$P" <<'PY'
import socket, sys, time
host, port = sys.argv[1], int(sys.argv[2])
def field(b): return len(b).to_bytes(2, "big") + b
def pkt(k, b):
    out = b""
    n = len(b)
    while True:
        x = n % 128; n //= 128
        out += bytes([x | 128]) if n else bytes([x])
        if not n: break
    return bytes([k]) + out + b
def recv_pkt(s, timeout=2.0):
    s.settimeout(timeout)
    h = s.recv(1)
    if not h: return None
    rem = 0; mult = 1; rl = b""
    while True:
        b = s.recv(1)[0]; rl += bytes([b]); rem += (b & 127) * mult
        if not (b & 128): break
        mult *= 128
    body = b""
    while len(body) < rem:
        chunk = s.recv(rem - len(body))
        if not chunk: raise EOFError
        body += chunk
    return bytes([h[0]]) + rl + body
s = socket.create_connection((host, port), timeout=2)
s.sendall(pkt(0x10, field(b"MQTT") + bytes([4, 0x02]) + (0).to_bytes(2, "big") + field(b"ka-zero")))
assert recv_pkt(s) == b"\x20\x02\x00\x00"
time.sleep(1.8)
s.sendall(b"\xc0\x00")
if recv_pkt(s) != b"\xd0\x00":
    print("FAIL: keepalive=0 client timed out"); raise SystemExit(1)
s.sendall(b"\xe0\x00"); s.close()
print("ok: keepalive=0 never times out")
PY
[ $? -eq 0 ] || fail=1

# 13. oversized remaining length (> 1 MiB) closes the connection without waiting for the body
python3 - "$H" "$P" <<'PY'
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
def field(b): return len(b).to_bytes(2, "big") + b
s = socket.create_connection((host, port), timeout=2)
body = field(b"MQTT") + bytes([4, 0x02]) + (60).to_bytes(2, "big") + field(b"big")
s.sendall(bytes([0x10, len(body)]) + body)
assert s.recv(4) == b"\x20\x02\x00\x00"
s.sendall(b"\x30\x81\x80\x40")  # remaining length 1048577 > MAX_PACKET
s.settimeout(1.0)
try:
    eof = s.recv(1) == b""
except (ConnectionResetError, OSError):
    eof = True
if not eof:
    print("FAIL: oversized packet did not close connection"); raise SystemExit(1)
s.close()
print("ok: oversized remaining length closes connection")
PY
[ $? -eq 0 ] || fail=1

# 14. fragmented connect/subscribe/publish + large payload reassembly over raw TCP
python3 - "$H" "$P" <<'PY'
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
def field(b): return len(b).to_bytes(2, "big") + b
def pkt(k, b):
    out = b""; n = len(b)
    while True:
        x = n % 128; n //= 128
        out += bytes([x | 128]) if n else bytes([x])
        if not n: break
    return bytes([k]) + out + b
def recv_pkt(s, timeout=3.0):
    s.settimeout(timeout)
    h = s.recv(1)
    if not h: raise EOFError("closed")
    rem = 0; mult = 1
    while True:
        b = s.recv(1)[0]; rem += (b & 127) * mult
        if not (b & 128): break
        mult *= 128
    body = b""
    while len(body) < rem:
        chunk = s.recv(rem - len(body))
        if not chunk: raise EOFError("short")
        body += chunk
    return h[0], body
def send_slow(s, data, step):
    for i in range(0, len(data), step):
        s.sendall(data[i:i+step])
def connect(cid):
    return pkt(0x10, field(b"MQTT") + bytes([4, 0x02]) + (60).to_bytes(2, "big") + field(cid))
sub = socket.create_connection((host, port), timeout=3)
send_slow(sub, connect(b"frag-sub"), 3)
assert recv_pkt(sub) == (0x20, b"\x00\x00")
sub.sendall(pkt(0x82, b"\x00\x01" + field(b"frag/#") + b"\x00"))
assert recv_pkt(sub) == (0x90, b"\x00\x01\x00")
pub = socket.create_connection((host, port), timeout=3)
send_slow(pub, connect(b"frag-pub"), 5)
assert recv_pkt(pub) == (0x20, b"\x00\x00")
payload = bytes([(i * 7) % 256 for i in range(6000)])
publish = pkt(0x30, field(b"frag/x") + payload)
send_slow(pub, publish, 137)
kind, body = recv_pkt(sub, timeout=3.0)
if kind != 0x30 or body[2:] != b"frag/x" + payload:
    print("FAIL: fragmented large publish mismatch", kind, len(body)); raise SystemExit(1)
sub.sendall(b"\xe0\x00"); pub.sendall(b"\xe0\x00")
sub.close(); pub.close()
print("ok: fragmented connect and large publish reassembly")
PY
[ $? -eq 0 ] || fail=1

# 15. malformed UTF-8/control topic and invalid filter close; inbound QoS2 completes PUBREC/PUBREL/PUBCOMP
python3 - "$H" "$P" <<'PY'
import socket, sys
host, port = sys.argv[1], int(sys.argv[2])
def field(b): return len(b).to_bytes(2, "big") + b
def pkt(k, b):
    out = b""; n = len(b)
    while True:
        x = n % 128; n //= 128
        out += bytes([x | 128]) if n else bytes([x])
        if not n: break
    return bytes([k]) + out + b
def connect(cid):
    return pkt(0x10, field(b"MQTT") + bytes([4, 0x02]) + (60).to_bytes(2, "big") + field(cid))
def expect_closed(s, what):
    s.settimeout(1.0)
    try:
        data = s.recv(1)
    except (ConnectionResetError, OSError):
        return
    if data != b"":
        print(f"FAIL: {what} did not close (got {data!r})"); raise SystemExit(1)
def fresh(cid):
    s = socket.create_connection((host, port), timeout=2)
    s.sendall(connect(cid)); assert s.recv(4) == b"\x20\x02\x00\x00"
    return s
s = fresh(b"bad-topic")
s.sendall(pkt(0x30, field(b"a\x01b") + b"x"))
expect_closed(s, "control char topic")
s = fresh(b"bad-filter")
s.sendall(pkt(0x82, b"\x00\x01" + field(b"a/#/b") + b"\x00"))
expect_closed(s, "invalid filter")
s = fresh(b"qos2-in")
s.sendall(pkt(0x34, field(b"q2") + b"\x00\x01" + b"x"))
s.settimeout(1.0)
if s.recv(4) != b"\x50\x02\x00\x01":
    print("FAIL: inbound qos2 publish did not get PUBREC"); raise SystemExit(1)
s.sendall(b"\x62\x02\x00\x01")
if s.recv(4) != b"\x70\x02\x00\x01":
    print("FAIL: PUBREL did not get PUBCOMP"); raise SystemExit(1)
s.sendall(b"\xc0\x00")
if s.recv(2) != b"\xd0\x00":
    print("FAIL: ping after QoS2 handshake failed"); raise SystemExit(1)
print("ok: malformed UTF-8/filter close; inbound QoS2 handshake completes")
PY
[ $? -eq 0 ] || fail=1


echo "fail=$fail"
exit $fail
