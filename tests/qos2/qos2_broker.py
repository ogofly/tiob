#!/usr/bin/env python3
"""Gatekeeper acceptance test for P1e: MQTT 3.1.1 QoS 2 (inbound + outbound).

Black-box over raw MQTT 3.1.1 sockets against ./tio.

Usage:
    python3 tests/qos2/qos2_broker.py [--bin ./tio]

Contract under test:
  - SUBACK grants requested QoS (0/1/2).
  - Inbound QoS 2: PUBLISH -> PUBREC; duplicate PUBLISH (same pid, DUP=1) -> PUBREC again
    without duplicate delivery; PUBREL -> PUBCOMP and delivery to subscribers once
    (aligned with Mosquitto: forwarding happens on PUBREL); duplicate/unknown PUBREL -> PUBCOMP.
  - Outbound QoS 2: PUBLISH qos2 -> client PUBREC -> broker PUBREL -> client PUBCOMP;
    retransmit PUBLISH DUP=1 until PUBREC, retransmit PUBREL until PUBCOMP (retry_ms).
    Shares max_inflight window and packet ids with QoS 1; waiting FIFO.
  - Retained and will QoS 2 are delivered at min(2, granted) with retain semantics.
  - clean=0 persistent sessions keep inbound and outbound QoS 2 state across reconnect:
    awaiting PUBREC -> resend PUBLISH DUP=1 same pid; awaiting PUBCOMP -> resend PUBREL;
    inbound PUBLISH awaiting PUBREL -> complete once PUBREL arrives after reconnect.
  - Unknown PUBREC gets PUBREL (Mosquitto parity); unknown PUBCOMP is ignored; malformed
    PUBREL/PUBREC/PUBCOMP flags or lengths close the connection.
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
        fd, self.log_path = tempfile.mkstemp(prefix="qos2-tio-", suffix=".log")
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
                time.sleep(0.15)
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


def connect_pkt(cid, clean=True, flags_extra=0, keepalive=60, extra=b""):
    flags = (0x02 if clean else 0x00) | flags_extra
    body = field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + field(cid) + extra
    return pkt(0x10, body)


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def publish_pkt(topic, payload=b"", qos=0, retain=False, dup=False, pkid=None):
    kind = 0x30 | (8 if dup else 0) | (qos << 1) | (1 if retain else 0)
    body = field(topic)
    if qos > 0:
        assert pkid is not None
        body += pkid.to_bytes(2, "big")
    return pkt(kind, body + payload)


def puback_pkt(pkid):
    return pkt(0x40, pkid.to_bytes(2, "big"))


def pubrec_pkt(pkid):
    return pkt(0x50, pkid.to_bytes(2, "big"))


def pubrel_pkt(pkid, kind=0x62):
    return pkt(kind, pkid.to_bytes(2, "big"))


def pubcomp_pkt(pkid):
    return pkt(0x70, pkid.to_bytes(2, "big"))


DISCONNECT = b"\xe0\x00"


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


def connect_session(port, cid, clean=True, flags_extra=0, extra=b""):
    end = time.time() + 1.5
    last = None
    while True:
        s = open_socket(port)
        s.sendall(connect_pkt(cid, clean=clean, flags_extra=flags_extra, extra=extra))
        st, kind, body = recv_packet(s, timeout=0.5)
        if st == "pkt" and kind == 0x20 and body is not None and len(body) == 2 and body[1] == 0:
            assert body[0] in (0, 1), body
            return s, bool(body[0] & 1)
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


def expect_kind(s, kind, body=None, timeout=1.5):
    st, k, b = recv_packet(s, timeout=timeout)
    assert st == "pkt" and k == kind, (hex(kind), st, k, b)
    if body is not None:
        assert b == body, (hex(kind), b, body)
    return b


def expect_puback(s, pkid, timeout=1.5):
    expect_kind(s, 0x40, pkid.to_bytes(2, "big"), timeout)


def expect_pubrec(s, pkid, timeout=1.5):
    expect_kind(s, 0x50, pkid.to_bytes(2, "big"), timeout)


def expect_pubrel(s, pkid, timeout=1.5):
    expect_kind(s, 0x62, pkid.to_bytes(2, "big"), timeout)


def expect_pubcomp(s, pkid, timeout=1.5):
    expect_kind(s, 0x70, pkid.to_bytes(2, "big"), timeout)


def parse_publish(kind, body):
    assert kind is not None and (kind & 0xF0) == 0x30, (kind, body)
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


def expect_publish(s, timeout=1.5):
    st, kind, body = recv_packet(s, timeout=timeout)
    assert st == "pkt", f"expected PUBLISH, got {st}"
    return parse_publish(kind, body)


def expect_no_publish(s, timeout=0.35):
    st, kind, body = recv_packet(s, timeout=timeout)
    assert st == "timeout", f"unexpected frame/state: {st} {kind} {body}"


def expect_closed(s, timeout=1.5):
    st, kind, body = recv_packet(s, timeout=timeout)
    assert st == "closed", f"expected connection close, got {st} {kind} {body}"


def ping_ok(s):
    s.sendall(b"\xc0\x00")
    st, kind, body = recv_packet(s)
    assert (st, kind, body) == ("pkt", 0xD0, b""), (st, kind, body)


def close_quiet(s):
    try:
        s.sendall(DISCONNECT)
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


def inbound_qos2(pub, topic, payload, pkid, retain=False):
    """Publisher-side QoS 2 handshake: PUBLISH -> PUBREC -> PUBREL -> PUBCOMP."""
    pub.sendall(publish_pkt(topic, payload, qos=2, retain=retain, pkid=pkid))
    expect_pubrec(pub, pkid)
    pub.sendall(pubrel_pkt(pkid))
    expect_pubcomp(pub, pkid)


def complete_outbound_qos2(sub, pub_pkt):
    """Subscriber-side QoS 2 handshake for a received PUBLISH."""
    assert pub_pkt["qos"] == 2 and pub_pkt["pkid"], pub_pkt
    sub.sendall(pubrec_pkt(pub_pkt["pkid"]))
    expect_pubrel(sub, pub_pkt["pkid"])
    sub.sendall(pubcomp_pkt(pub_pkt["pkid"]))


# ---- tests ------------------------------------------------------------------

def test_suback_grants_0_1_2(bin_path):
    b = BrokerProc(bin_path).start()
    try:
        c, _ = connect_session(b.port, b"c")
        assert subscribe_code(c, 1, b"g0", 0) == 0
        assert subscribe_code(c, 2, b"g1", 1) == 1
        assert subscribe_code(c, 3, b"g2", 2) == 2, "QoS 2 subscription must be granted 2"
        # Re-subscribe replaces the granted QoS.
        assert subscribe_code(c, 4, b"g2", 1) == 1
        close_quiet(c)
    finally:
        b.stop()


def test_inbound_qos2_delivery_and_dedupe(bin_path):
    b = BrokerProc(bin_path).start()
    try:
        watch, _ = connect_session(b.port, b"watch")
        assert subscribe_code(watch, 1, b"q2/#", 1) == 1
        pub, _ = connect_session(b.port, b"pub")

        pub.sendall(publish_pkt(b"q2/x", b"hi", qos=2, pkid=7))
        expect_pubrec(pub, 7)
        expect_no_publish(watch, timeout=0.25)  # not forwarded before PUBREL

        # Duplicate PUBLISH (DUP=1, same pid) before PUBREL: PUBREC again, still not forwarded.
        pub.sendall(publish_pkt(b"q2/x", b"hi", qos=2, dup=True, pkid=7))
        expect_pubrec(pub, 7)
        expect_no_publish(watch, timeout=0.25)

        pub.sendall(pubrel_pkt(7))
        expect_pubcomp(pub, 7)
        p = expect_publish(watch)
        assert p["qos"] == 1 and p["dup"] is False and p["retain"] is False, p
        assert p["topic"] == "q2/x" and p["payload"] == b"hi" and p["pkid"] not in (None, 0), p
        watch.sendall(puback_pkt(p["pkid"]))
        expect_no_publish(watch, timeout=0.25)

        # Duplicate PUBREL is idempotent: PUBCOMP again, no second delivery.
        pub.sendall(pubrel_pkt(7))
        expect_pubcomp(pub, 7)
        expect_no_publish(watch, timeout=0.25)

        # Same pid can be reused for a new message afterwards and is delivered once.
        pub.sendall(publish_pkt(b"q2/x", b"hi2", qos=2, pkid=7))
        expect_pubrec(pub, 7)
        pub.sendall(pubrel_pkt(7))
        expect_pubcomp(pub, 7)
        p2 = expect_publish(watch)
        assert p2["payload"] == b"hi2" and p2["qos"] == 1, p2
        watch.sendall(puback_pkt(p2["pkid"]))
        expect_no_publish(watch, timeout=0.25)

        # QoS 0 subscriber gets the QoS 2 publish downgraded to QoS 0.
        watch0, _ = connect_session(b.port, b"watch0")
        assert subscribe_code(watch0, 1, b"q2/#", 0) == 0
        inbound_qos2(pub, b"q2/y", b"lo", 8)
        p0 = expect_publish(watch0)
        assert p0["qos"] == 0 and p0["pkid"] is None and p0["payload"] == b"lo", p0
        close_quiet(pub)
        close_quiet(watch)
        close_quiet(watch0)
    finally:
        b.stop()


def test_outbound_qos2_handshake_and_window(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_INFLIGHT": 1, "TIO_RETRY_MS": 60000}).start()
    try:
        sub, _ = connect_session(b.port, b"sub")
        assert subscribe_code(sub, 1, b"o/#", 2) == 2
        pub, _ = connect_session(b.port, b"pub")

        inbound_qos2(pub, b"o/x", b"m1", 5)
        f1 = expect_publish(sub)
        assert f1["qos"] == 2 and f1["dup"] is False and f1["retain"] is False, f1
        assert f1["topic"] == "o/x" and f1["payload"] == b"m1" and f1["pkid"] not in (None, 0), f1
        pid = f1["pkid"]

        # Window is 1 and pid is unacked: second message waits.
        inbound_qos2(pub, b"o/x", b"m2", 6)
        expect_no_publish(sub, timeout=0.3)

        # PUBREC -> broker PUBREL; still no second message until PUBCOMP.
        sub.sendall(pubrec_pkt(pid))
        expect_pubrel(sub, pid)
        expect_no_publish(sub, timeout=0.3)

        sub.sendall(pubcomp_pkt(pid))
        f2 = expect_publish(sub, timeout=1.0)
        assert f2["qos"] == 2 and f2["dup"] is False and f2["payload"] == b"m2", f2
        assert f2["pkid"] not in (None, 0), f2
        complete_outbound_qos2(sub, f2)
        expect_no_publish(sub, timeout=0.3)
        ping_ok(sub)
        ping_ok(pub)
        close_quiet(sub)
        close_quiet(pub)
    finally:
        b.stop()


def test_outbound_qos2_retransmission(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_INFLIGHT": 1, "TIO_RETRY_MS": 300}).start()
    try:
        sub, _ = connect_session(b.port, b"sub")
        assert subscribe_code(sub, 1, b"rt", 2) == 2
        pub, _ = connect_session(b.port, b"pub")
        inbound_qos2(pub, b"rt", b"p", 9)

        f1 = expect_publish(sub, timeout=1.0)
        assert f1["qos"] == 2 and f1["dup"] is False and f1["payload"] == b"p", f1
        pid = f1["pkid"]
        # No PUBREC: retransmission PUBLISH with DUP=1, same pid.
        f2 = expect_publish(sub, timeout=1.5)
        assert f2["qos"] == 2 and f2["dup"] is True and f2["pkid"] == pid, (f1, f2)
        assert f2["payload"] == b"p", f2

        # PUBREC -> broker sends PUBREL and stops resending PUBLISH.
        sub.sendall(pubrec_pkt(pid))
        # Tolerate one already-scheduled duplicate PUBLISH in flight.
        got_rel = False
        deadline = time.time() + 1.5
        while time.time() < deadline:
            st, kind, body = recv_packet(sub, timeout=1.0)
            assert st == "pkt", (st, kind, body)
            if kind == 0x62:
                assert body == pid.to_bytes(2, "big"), body
                got_rel = True
                break
            assert (kind & 0xF0) == 0x30, (kind, body)
            parsed = parse_publish(kind, body)
            assert parsed["dup"] is True and parsed["pkid"] == pid, parsed
        assert got_rel, "broker did not send PUBREL after PUBREC"

        # No PUBCOMP: PUBREL is retransmitted (same pid).
        expect_pubrel(sub, pid, timeout=1.5)
        sub.sendall(pubcomp_pkt(pid))
        expect_no_publish(sub, timeout=0.8)
        ping_ok(sub)

        # Session still works for a fresh message.
        inbound_qos2(pub, b"rt", b"q", 10)
        f3 = expect_publish(sub, timeout=1.0)
        assert f3["qos"] == 2 and f3["dup"] is False and f3["payload"] == b"q", f3
        complete_outbound_qos2(sub, f3)
        close_quiet(sub)
        close_quiet(pub)
    finally:
        b.stop()


def test_retained_and_will_qos2(bin_path):
    b = BrokerProc(bin_path).start()
    try:
        pub, _ = connect_session(b.port, b"pub")
        inbound_qos2(pub, b"r/1", b"rv", 5, retain=True)

        sub2, _ = connect_session(b.port, b"sub2")
        assert subscribe_code(sub2, 1, b"r/#", 2) == 2
        p2 = expect_publish(sub2)
        assert p2["qos"] == 2 and p2["retain"] is True and p2["dup"] is False, p2
        assert p2["topic"] == "r/1" and p2["payload"] == b"rv", p2
        complete_outbound_qos2(sub2, p2)
        expect_no_publish(sub2, timeout=0.25)

        sub1, _ = connect_session(b.port, b"sub1")
        assert subscribe_code(sub1, 1, b"r/#", 1) == 1
        p1 = expect_publish(sub1)
        assert p1["qos"] == 1 and p1["retain"] is True and p1["pkid"] not in (None, 0), p1
        assert p1["payload"] == b"rv", p1
        sub1.sendall(puback_pkt(p1["pkid"]))

        sub0, _ = connect_session(b.port, b"sub0")
        assert subscribe_code(sub0, 1, b"r/#", 0) == 0
        p0 = expect_publish(sub0)
        assert p0["qos"] == 0 and p0["retain"] is True and p0["pkid"] is None, p0
        assert p0["payload"] == b"rv", p0

        # Will QoS 2 delivered natively to a QoS 2 subscriber.
        watch, _ = connect_session(b.port, b"watch")
        assert subscribe_code(watch, 1, b"will/#", 2) == 2
        will = field(b"will/w") + field(b"bye")
        v, _ = connect_session(b.port, b"v", flags_extra=0x04 | (2 << 3), extra=will)
        v.close()  # abnormal close -> will fires
        wp = expect_publish(watch, timeout=2.0)
        assert wp["qos"] == 2 and wp["dup"] is False and wp["retain"] is False, wp
        assert wp["topic"] == "will/w" and wp["payload"] == b"bye" and wp["pkid"] not in (None, 0), wp
        complete_outbound_qos2(watch, wp)
        expect_no_publish(watch, timeout=0.25)
        close_quiet(pub)
        close_quiet(sub2)
        close_quiet(sub1)
        close_quiet(sub0)
        close_quiet(watch)
    finally:
        b.stop()


def test_outbound_qos2_persistent_reconnect_states(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                               "TIO_MAX_INFLIGHT": 1}).start()
    try:
        c, sp = connect_session(b.port, b"p2", clean=False)
        assert sp is False
        assert subscribe_code(c, 1, b"per", 2) == 2
        pub, _ = connect_session(b.port, b"pub", clean=True)
        inbound_qos2(pub, b"per", b"m1", 1)
        f1 = expect_publish(c)
        assert f1["qos"] == 2 and f1["dup"] is False and f1["payload"] == b"m1", f1
        pid = f1["pkid"]

        # Abrupt disconnect while awaiting PUBREC.
        c.close()
        time.sleep(0.25)
        c2, sp2 = connect_session(b.port, b"p2", clean=False)
        assert sp2 is True
        r1 = expect_publish(c2, timeout=1.5)
        assert r1["qos"] == 2 and r1["dup"] is True and r1["pkid"] == pid, (f1, r1)
        assert r1["payload"] == b"m1", r1

        # PUBREC received, PUBREL sent, but no PUBCOMP before disconnect.
        c2.sendall(pubrec_pkt(pid))
        expect_pubrel(c2, pid)
        c2.close()
        time.sleep(0.25)
        c3, sp3 = connect_session(b.port, b"p2", clean=False)
        assert sp3 is True
        expect_pubrel(c3, pid, timeout=1.5)
        expect_no_publish(c3, timeout=0.25)
        c3.sendall(pubcomp_pkt(pid))
        expect_no_publish(c3, timeout=0.25)

        # Session continues normally afterwards.
        inbound_qos2(pub, b"per", b"m2", 2)
        f2 = expect_publish(c3, timeout=1.0)
        assert f2["qos"] == 2 and f2["dup"] is False and f2["payload"] == b"m2", f2
        complete_outbound_qos2(c3, f2)
        close_quiet(c3)
        close_quiet(pub)
    finally:
        b.stop()


def test_inbound_qos2_persistent_reconnect(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000}).start()
    try:
        watch, _ = connect_session(b.port, b"watch", clean=True)
        assert subscribe_code(watch, 1, b"ip/#", 1) == 1

        # clean=0 publisher sends QoS 2 PUBLISH, gets PUBREC, disconnects before PUBREL.
        pub, sp = connect_session(b.port, b"ipub", clean=False)
        assert sp is False
        pub.sendall(publish_pkt(b"ip/x", b"v", qos=2, pkid=3))
        expect_pubrec(pub, 3)
        pub.close()
        time.sleep(0.25)
        expect_no_publish(watch, timeout=0.25)

        # Resume and send PUBREL: PUBCOMP + exactly one delivery.
        pub2, sp2 = connect_session(b.port, b"ipub", clean=False)
        assert sp2 is True
        pub2.sendall(pubrel_pkt(3))
        expect_pubcomp(pub2, 3)
        p = expect_publish(watch)
        assert p["qos"] == 1 and p["payload"] == b"v", p
        watch.sendall(puback_pkt(p["pkid"]))
        expect_no_publish(watch, timeout=0.25)
        close_quiet(pub2)

        # clean=1 publisher drops incomplete inbound QoS 2 state on disconnect.
        pubc, _ = connect_session(b.port, b"ipc1", clean=True)
        pubc.sendall(publish_pkt(b"ip/x", b"gone", qos=2, pkid=4))
        expect_pubrec(pubc, 4)
        pubc.close()
        time.sleep(0.2)
        pubc2, spc2 = connect_session(b.port, b"ipc1", clean=True)
        assert spc2 is False
        pubc2.sendall(pubrel_pkt(4))
        expect_pubcomp(pubc2, 4)  # unknown/expired pubrel still completes idempotently
        expect_no_publish(watch, timeout=0.3)
        close_quiet(pubc2)
        close_quiet(watch)
    finally:
        b.stop()


def test_unknown_pubrel_pubrec_pubcomp_and_bad_flags(bin_path):
    b = BrokerProc(bin_path).start()
    try:
        c, _ = connect_session(b.port, b"ack")
        # Unknown PUBREL completes with PUBCOMP.
        c.sendall(pubrel_pkt(0x1234))
        expect_pubcomp(c, 0x1234)
        # Unknown PUBREC is answered with PUBREL (Mosquitto parity).
        c.sendall(pubrec_pkt(9))
        expect_pubrel(c, 9)
        # Unknown PUBCOMP is ignored; connection stays healthy.
        c.sendall(pubcomp_pkt(9))
        ping_ok(c)
        close_quiet(c)

        # Malformed control packets close the connection.
        for payload in [
            pubrel_pkt(1, kind=0x60),                 # PUBREL must be 0x62
            pkt(0x62, b"\x00\x01\x00"),                # PUBREL wrong length
            pubrec_pkt(1)[:1] + bytes([1]) + b"\x00",   # PUBREC wrong length
            pkt(0x52, b"\x00\x01"),                    # PUBREC wrong flags
            pkt(0x72, b"\x00\x01"),                    # PUBCOMP wrong flags
        ]:
            x, _ = connect_session(b.port, b"bad")
            x.sendall(payload)
            expect_closed(x, timeout=1.5)
            x.close()
    finally:
        b.stop()


TESTS = [
    ("suback grants 0/1/2", test_suback_grants_0_1_2),
    ("inbound qos2 delivery and dedupe", test_inbound_qos2_delivery_and_dedupe),
    ("outbound qos2 handshake and window", test_outbound_qos2_handshake_and_window),
    ("outbound qos2 retransmission", test_outbound_qos2_retransmission),
    ("retained and will qos2", test_retained_and_will_qos2),
    ("outbound qos2 persistent reconnect states", test_outbound_qos2_persistent_reconnect_states),
    ("inbound qos2 persistent reconnect", test_inbound_qos2_persistent_reconnect),
    ("unknown acks and bad flags", test_unknown_pubrel_pubrec_pubcomp_and_bad_flags),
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
            print(f"ok: qos2/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: qos2/{name}: {type(e).__name__}: {e}")
    print(f"qos2: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
