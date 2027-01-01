#!/usr/bin/env python3
"""Gatekeeper acceptance test for P1c: MQTT 3.1.1 QoS 1 (outbound + inbound).

Black-box over raw MQTT 3.1.1 sockets against ./tio with limit/timer env overrides.

Usage:
    python3 tests/qos1/qos1_broker.py [--bin ./tio]

Contract under test:
  - SUBACK grants requested QoS (0/1/2); QoS 1 delivery details are covered here.
  - Delivery QoS = min(publish QoS, subscription granted QoS), including retained replay
    and wills (will QoS capped at 1).
  - Outbound QoS 1 PUBLISH: packet id != 0, DUP=0 first time; acked by client PUBACK.
  - Outbound in-flight window: TIO_MAX_INFLIGHT (default >= 1); excess QoS 1 deliveries
    wait FIFO and are sent as slots free. Packet ids unique among in-flight messages.
  - Retransmission: after TIO_RETRY_MS without PUBACK, resend same packet id with DUP=1;
    stop after PUBACK.
  - Unknown / duplicate PUBACK is ignored (no state corruption, window unchanged).
  - Retained message keeps its publish QoS (capped at 1) and is replayed at
    min(stored QoS, granted QoS) with retain=1.
"""
import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time


class BrokerProc:
    def __init__(self, bin_path, env_extra=None):
        self.bin_path = bin_path
        self.env_extra = env_extra or {}
        self.proc = None
        self.port = None
        self.log_path = None

    def start(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        self.port = s.getsockname()[1]
        s.close()
        env = dict(os.environ)
        env["PORT"] = str(self.port)
        for k, v in self.env_extra.items():
            env[k] = str(v)
        fd, self.log_path = tempfile.mkstemp(prefix="qos1-tio-", suffix=".log")
        self.log_file = os.fdopen(fd, "wb")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=self.log_file, stderr=subprocess.STDOUT)
        end = time.time() + 4.0
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError("broker exited during startup: " + self._log_tail())
            try:
                c = socket.create_connection(("127.0.0.1", self.port), timeout=0.2)
                c.close()
                time.sleep(0.15)  # let the probe connection be reaped
                return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("broker did not listen: " + self._log_tail())

    def _log_tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-2000:].decode("utf-8", "replace")
        except OSError:
            return ""

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        try:
            self.log_file.close()
        except OSError:
            pass
        try:
            os.unlink(self.log_path)
        except OSError:
            pass


# ---- raw MQTT 3.1.1 helpers -------------------------------------------------

def field(b):
    return len(b).to_bytes(2, "big") + b


def enc_rem(n):
    out = b""
    while True:
        x = n % 128
        n //= 128
        if n:
            out += bytes([x | 128])
        else:
            return out + bytes([x])


def pkt(kind, body):
    return bytes([kind]) + enc_rem(len(body)) + body


def connect_pkt(cid, flags=0x02, keepalive=60, extra=b""):
    body = field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + field(cid) + extra
    return pkt(0x10, body)


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def unsubscribe_pkt(pkid, filt):
    return pkt(0xA2, pkid.to_bytes(2, "big") + field(filt))


def publish_pkt(topic, payload=b"", qos=0, retain=False, dup=False, pkid=None):
    kind = 0x30 | (8 if dup else 0) | (qos << 1) | (1 if retain else 0)
    body = field(topic)
    if qos > 0:
        assert pkid is not None
        body += pkid.to_bytes(2, "big")
    return pkt(kind, body + payload)


def puback_pkt(pkid):
    return pkt(0x40, pkid.to_bytes(2, "big"))


def open_socket(port):
    return socket.create_connection(("127.0.0.1", port), timeout=2.0)


def recv_packet(s, timeout=1.5):
    """Returns (status, kind, body): status is 'pkt', 'timeout' or 'closed'."""
    s.settimeout(timeout)
    try:
        first = s.recv(1)
    except socket.timeout:
        return ("timeout", None, None)
    except (ConnectionResetError, BrokenPipeError, OSError):
        return ("closed", None, None)
    if not first:
        return ("closed", None, None)
    kind = first[0]
    rem = 0
    mult = 1
    try:
        while True:
            b = s.recv(1)
            if not b:
                return ("closed", kind, None)
            x = b[0]
            rem += (x & 127) * mult
            if not (x & 128):
                break
            mult *= 128
        body = b""
        while len(body) < rem:
            chunk = s.recv(rem - len(body))
            if not chunk:
                return ("closed", kind, None)
            body += chunk
    except socket.timeout:
        return ("timeout", kind, None)
    except (ConnectionResetError, BrokenPipeError, OSError):
        return ("closed", kind, None)
    return ("pkt", kind, body)


def connect_ok(port, cid, flags=0x02, extra=b""):
    end = time.time() + 1.5
    last = None
    while True:
        s = open_socket(port)
        s.sendall(connect_pkt(cid, flags=flags, extra=extra))
        st, kind, body = recv_packet(s, timeout=0.5)
        if (st, kind, body) == ("pkt", 0x20, b"\x00\x00"):
            return s
        last = (st, kind, body)
        s.close()
        if time.time() >= end:
            break
        time.sleep(0.05)
    raise AssertionError((cid, last))


def subscribe_code(s, pkid, filt, qos):
    s.sendall(subscribe_pkt(pkid, filt, qos))
    st, kind, body = recv_packet(s)
    assert (st, kind) == ("pkt", 0x90), (filt, qos, st, kind, body)
    assert body[:2] == pkid.to_bytes(2, "big"), (filt, body)
    return body[2]


def expect_puback(s, pkid, timeout=1.5):
    st, kind, body = recv_packet(s, timeout=timeout)
    assert (st, kind, body) == ("pkt", 0x40, pkid.to_bytes(2, "big")), (pkid, st, kind, body)


def parse_publish(kind, body):
    assert kind is not None and (kind & 0xF0) == 0x30, (hex(kind) if kind else None, body)
    qos = (kind >> 1) & 3
    dup = bool(kind & 0x08)
    retain = bool(kind & 0x01)
    tlen = int.from_bytes(body[:2], "big")
    topic = body[2:2 + tlen].decode()
    rest = body[2 + tlen:]
    pkid = None
    if qos > 0:
        pkid = int.from_bytes(rest[:2], "big")
        payload = rest[2:]
    else:
        payload = rest
    return {"qos": qos, "dup": dup, "retain": retain, "topic": topic,
            "pkid": pkid, "payload": payload}


def recv_publish(s, timeout=1.5):
    st, kind, body = recv_packet(s, timeout=timeout)
    if st != "pkt":
        return (st, None)
    return ("pkt", parse_publish(kind, body))


def expect_publish(s, timeout=1.5):
    st, pub = recv_publish(s, timeout=timeout)
    assert st == "pkt", f"expected PUBLISH, got {st}"
    return pub


def expect_no_publish(s, timeout=0.35):
    st, pub = recv_publish(s, timeout=timeout)
    assert st == "timeout", f"unexpected frame/state: {st} {pub}"
    return None


def ping_ok(s):
    s.sendall(b"\xc0\x00")
    st, kind, body = recv_packet(s)
    assert (st, kind, body) == ("pkt", 0xD0, b""), (st, kind, body)


def send_puback(s, pkid):
    s.sendall(puback_pkt(pkid))


def close_quiet(s):
    try:
        s.sendall(b"\xe0\x00")
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


# ---- tests ------------------------------------------------------------------

def test_suback_grants_requested_qos(bin_path):
    # Since QoS 2 is supported, SUBACK grants the requested QoS as-is (0/1/2).
    b = BrokerProc(bin_path).start()
    try:
        c = connect_ok(b.port, b"c")
        assert subscribe_code(c, 1, b"g0", 0) == 0
        assert subscribe_code(c, 2, b"g1", 1) == 1
        assert subscribe_code(c, 3, b"g2", 2) == 2, "QoS 2 request must be granted 2"
        close_quiet(c)
    finally:
        b.stop()


def test_delivery_qos_and_downgrade(bin_path):
    b = BrokerProc(bin_path).start()
    try:
        sub0 = connect_ok(b.port, b"sub0")
        assert subscribe_code(sub0, 1, b"d0", 0) == 0
        sub1 = connect_ok(b.port, b"sub1")
        assert subscribe_code(sub1, 1, b"d1", 1) == 1
        pub = connect_ok(b.port, b"pub")

        # QoS 1 publish -> QoS 1 subscriber receives QoS 1 with a packet id, publisher PUBACKed.
        pub.sendall(publish_pkt(b"d1", b"m1", qos=1, pkid=5))
        expect_puback(pub, 5)
        p = expect_publish(sub1)
        assert p["qos"] == 1 and p["dup"] is False and p["retain"] is False, p
        assert p["topic"] == "d1" and p["payload"] == b"m1" and p["pkid"] not in (None, 0), p
        send_puback(sub1, p["pkid"])
        ping_ok(sub1)

        # QoS 1 publish -> QoS 0 subscriber is downgraded to QoS 0 (no packet id).
        pub.sendall(publish_pkt(b"d0", b"m2", qos=1, pkid=6))
        expect_puback(pub, 6)
        p = expect_publish(sub0)
        assert p["qos"] == 0 and p["pkid"] is None and p["payload"] == b"m2", p
        expect_no_publish(sub1)

        # QoS 0 publish -> QoS 1 subscriber gets QoS 0.
        pub.sendall(publish_pkt(b"d1", b"m3", qos=0))
        p = expect_publish(sub1)
        assert p["qos"] == 0 and p["pkid"] is None and p["payload"] == b"m3", p
        ping_ok(sub1)
        close_quiet(pub)
        close_quiet(sub0)
        close_quiet(sub1)
    finally:
        b.stop()


def test_retained_qos(bin_path):
    b = BrokerProc(bin_path).start()
    try:
        pub = connect_ok(b.port, b"pub")
        pub.sendall(publish_pkt(b"r/1", b"rv", qos=1, retain=True, pkid=7))
        expect_puback(pub, 7)

        sub1 = connect_ok(b.port, b"sub1")
        assert subscribe_code(sub1, 1, b"r/#", 1) == 1
        p = expect_publish(sub1)
        assert p["qos"] == 1 and p["retain"] is True and p["dup"] is False, p
        assert p["topic"] == "r/1" and p["payload"] == b"rv" and p["pkid"] not in (None, 0), p
        send_puback(sub1, p["pkid"])
        ping_ok(sub1)

        sub0 = connect_ok(b.port, b"sub0")
        assert subscribe_code(sub0, 2, b"r/#", 0) == 0
        p = expect_publish(sub0)
        assert p["qos"] == 0 and p["retain"] is True and p["pkid"] is None, p
        assert p["topic"] == "r/1" and p["payload"] == b"rv", p
        close_quiet(pub)
        close_quiet(sub0)
        close_quiet(sub1)
    finally:
        b.stop()


def test_inflight_window_and_packet_ids(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_INFLIGHT": 3, "TIO_RETRY_MS": 60000}).start()
    try:
        sub = connect_ok(b.port, b"sub")
        assert subscribe_code(sub, 1, b"w", 1) == 1
        pub = connect_ok(b.port, b"pub")
        for i in range(5):
            pub.sendall(publish_pkt(b"w", ("m%d" % i).encode(), qos=1, pkid=10 + i))
        for i in range(5):
            expect_puback(pub, 10 + i)

        first = [expect_publish(sub, timeout=1.0) for _ in range(3)]
        expect_no_publish(sub, timeout=0.4)
        assert [p["payload"] for p in first] == [b"m0", b"m1", b"m2"], first
        assert all(p["qos"] == 1 and not p["dup"] for p in first), first
        pids = [p["pkid"] for p in first]
        assert len(set(pids)) == 3 and all(1 <= x <= 65535 for x in pids), pids

        # Acking one frees exactly one slot -> m3 arrives, DUP=0, id unique among remaining.
        send_puback(sub, pids[0])
        p3 = expect_publish(sub, timeout=1.0)
        expect_no_publish(sub, timeout=0.3)
        assert p3["payload"] == b"m3" and p3["qos"] == 1 and p3["dup"] is False, p3
        remaining = {pids[1], pids[2]}
        assert p3["pkid"] not in remaining and 1 <= p3["pkid"] <= 65535, (p3, remaining)

        # Ack another -> m4 arrives, id unique among the remaining two in-flight ids.
        send_puback(sub, pids[1])
        p4 = expect_publish(sub, timeout=1.0)
        assert p4["payload"] == b"m4" and p4["qos"] == 1 and p4["dup"] is False, p4
        remaining = {pids[2], p3["pkid"]}
        assert p4["pkid"] not in remaining and 1 <= p4["pkid"] <= 65535, (p4, remaining)
        expect_no_publish(sub, timeout=0.3)

        # Ack the rest; nothing more is pending.
        for pk in [pids[2], p3["pkid"], p4["pkid"]]:
            send_puback(sub, pk)
        expect_no_publish(sub, timeout=0.4)
        ping_ok(sub)
        ping_ok(pub)
        close_quiet(sub)
        close_quiet(pub)
    finally:
        b.stop()


def test_retransmission_dup_until_puback(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_INFLIGHT": 1, "TIO_RETRY_MS": 300}).start()
    try:
        sub = connect_ok(b.port, b"sub")
        assert subscribe_code(sub, 1, b"rt", 1) == 1
        pub = connect_ok(b.port, b"pub")
        pub.sendall(publish_pkt(b"rt", b"p1", qos=1, pkid=11))
        expect_puback(pub, 11)

        f1 = expect_publish(sub, timeout=1.0)
        assert f1["qos"] == 1 and f1["dup"] is False and f1["payload"] == b"p1", f1
        pid = f1["pkid"]
        assert pid not in (None, 0)

        # No ack: retransmission with DUP=1, same packet id and payload.
        f2 = expect_publish(sub, timeout=1.5)
        assert f2["qos"] == 1 and f2["dup"] is True and f2["pkid"] == pid, (f1, f2)
        assert f2["payload"] == b"p1" and f2["topic"] == "rt" and f2["retain"] is False, f2

        # Acking stops retransmission; wait longer than two retry periods.
        send_puback(sub, pid)
        expect_no_publish(sub, timeout=0.9)
        ping_ok(sub)

        # The slot is free again and the next message is a fresh DUP=0 delivery.
        pub.sendall(publish_pkt(b"rt", b"p2", qos=1, pkid=12))
        expect_puback(pub, 12)
        f3 = expect_publish(sub, timeout=1.0)
        assert f3["qos"] == 1 and f3["dup"] is False and f3["payload"] == b"p2", f3
        send_puback(sub, f3["pkid"])
        expect_no_publish(sub, timeout=0.6)
        close_quiet(sub)
        close_quiet(pub)
    finally:
        b.stop()


def test_unknown_and_duplicate_puback_ignored(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_INFLIGHT": 2, "TIO_RETRY_MS": 60000}).start()
    try:
        sub = connect_ok(b.port, b"sub")
        assert subscribe_code(sub, 1, b"u", 1) == 1
        pub = connect_ok(b.port, b"pub")
        pub.sendall(publish_pkt(b"u", b"m1", qos=1, pkid=1))
        pub.sendall(publish_pkt(b"u", b"m2", qos=1, pkid=2))
        expect_puback(pub, 1)
        expect_puback(pub, 2)
        f1 = expect_publish(sub, timeout=1.0)
        f2 = expect_publish(sub, timeout=1.0)
        a, c = f1["pkid"], f2["pkid"]
        assert a != c and a and c, (f1, f2)
        assert (f1["payload"], f2["payload"]) == (b"m1", b"m2")

        # Unknown packet ids are ignored: the window stays full, a third message waits.
        unknown = next(x for x in range(1, 65536) if x not in (a, c))
        send_puback(sub, unknown)
        send_puback(sub, unknown)
        pub.sendall(publish_pkt(b"u", b"m3", qos=1, pkid=3))
        expect_puback(pub, 3)
        expect_no_publish(sub, timeout=0.35)

        # Duplicate PUBACK for one id frees exactly one slot (not two) and does not corrupt state.
        send_puback(sub, a)
        send_puback(sub, a)
        f3 = expect_publish(sub, timeout=1.0)
        assert f3["payload"] == b"m3" and f3["dup"] is False, f3
        pub.sendall(publish_pkt(b"u", b"m4", qos=1, pkid=4))
        expect_puback(pub, 4)
        # Window must be full again (the duplicate PUBACK must not have freed a second slot).
        expect_no_publish(sub, timeout=0.35)

        send_puback(sub, c)
        f4 = expect_publish(sub, timeout=1.0)
        assert f4["payload"] == b"m4" and f4["dup"] is False, f4
        send_puback(sub, f3["pkid"])
        send_puback(sub, f4["pkid"])
        ping_ok(sub)
        ping_ok(pub)
        close_quiet(sub)
        close_quiet(pub)
    finally:
        b.stop()


def test_will_qos2_delivered_at_min_with_granted(bin_path):
    # The watcher is granted QoS 1, so a will sent with QoS 1 or 2 arrives at QoS 1.
    b = BrokerProc(bin_path).start()
    try:
        watch = connect_ok(b.port, b"watch")
        assert subscribe_code(watch, 1, b"will/#", 1) == 1

        # Victim 1: will QoS 1.
        will = field(b"will/x") + field(b"bye")
        v1 = connect_ok(b.port, b"v1", flags=0x02 | 0x04 | (1 << 3), extra=will)
        v1.close()  # abnormal: will fires
        p = expect_publish(watch, timeout=2.0)
        assert p["qos"] == 1 and p["dup"] is False and p["topic"] == "will/x" and p["payload"] == b"bye", p
        assert p["pkid"] not in (None, 0)
        send_puback(watch, p["pkid"])

        # Victim 2: will QoS 2, watcher granted 1 -> min(2, 1) = QoS 1.
        v2 = connect_ok(b.port, b"v2", flags=0x02 | 0x04 | (2 << 3), extra=will)
        v2.close()
        p2 = expect_publish(watch, timeout=2.0)
        assert p2["qos"] == 1 and p2["dup"] is False and p2["payload"] == b"bye", p2
        send_puback(watch, p2["pkid"])
        ping_ok(watch)
        close_quiet(watch)
    finally:
        b.stop()


TESTS = [
    ("suback grants requested qos", test_suback_grants_requested_qos),
    ("delivery qos and downgrade", test_delivery_qos_and_downgrade),
    ("retained qos", test_retained_qos),
    ("inflight window and packet ids", test_inflight_window_and_packet_ids),
    ("retransmission DUP until PUBACK", test_retransmission_dup_until_puback),
    ("unknown and duplicate PUBACK ignored", test_unknown_and_duplicate_puback_ignored),
    ("will qos2 delivered at min with granted", test_will_qos2_delivered_at_min_with_granted),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    failed = 0
    for name, fn in TESTS:
        try:
            fn(args.bin)
            print(f"ok: qos1/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: qos1/{name}: {type(e).__name__}: {e}")
    print(f"qos1: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
