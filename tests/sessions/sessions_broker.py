#!/usr/bin/env python3
"""Gatekeeper acceptance test for P1d: MQTT 3.1.1 clean/persistent sessions (in memory).

Black-box over raw MQTT 3.1.1 sockets against ./tio with env overrides.

Usage:
    python3 tests/sessions/sessions_broker.py [--bin ./tio]

Contract under test:
  - clean=1: fresh session every connect, session_present=0, state discarded on disconnect.
  - clean=0: persistent in-memory session keyed by client id; CONNACK session_present=1 when
    an existing session is resumed, 0 when new or discarded.
  - Persistent state: subscriptions, granted QoS, unacked QoS 1 inflight (retransmitted on
    reconnect with DUP=1 and the same packet id), and pending QoS 1 deliveries (FIFO).
  - Offline queue: QoS 1 publishes matching the offline session's subscriptions are queued
    (QoS 0 is dropped); bounded by TIO_MAX_QUEUED_BYTES (logical frame bytes), overflow drops
    the new message; FIFO order, promoted into inflight as the window allows after reconnect.
  - Session expiry: TIO_SESSION_EXPIRY_MS after disconnect (not while connected) the stored
    session is removed (subscriptions, queued messages, session_present back to 0).
  - Offline session cap: TIO_MAX_OFFLINE_SESSIONS; when exceeded the oldest offline session
    is evicted.
  - Takeover with same client id: old connection closed; clean=0 new connection resumes the
    persistent session (session_present=1, inflight retransmitted DUP=1); clean=1 discards it.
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
        fd, self.log_path = tempfile.mkstemp(prefix="sessions-tio-", suffix=".log")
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


def connect_pkt(cid, clean=True, flags_extra=0, keepalive=60, extra=b""):
    flags = (0x02 if clean else 0x00) | flags_extra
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
    """Connect and return (socket, session_present)."""
    end = time.time() + 1.5
    last = None
    while True:
        s = open_socket(port)
        s.sendall(connect_pkt(cid, clean=clean, flags_extra=flags_extra, extra=extra))
        st, kind, body = recv_packet(s, timeout=0.5)
        if st == "pkt" and kind == 0x20 and body is not None and len(body) == 2 and body[1] == 0:
            sp = bool(body[0] & 1)
            assert body[0] in (0, 1), body
            return s, sp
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


def send_puback(s, pkid):
    s.sendall(puback_pkt(pkid))


def disconnect_clean(s):
    try:
        s.sendall(DISCONNECT)
        time.sleep(0.15)  # let the broker process DISCONNECT before closing
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


def close_quiet(s):
    try:
        s.sendall(DISCONNECT)
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


def publish_qos1_acked(pub, topic, payload, pkid):
    pub.sendall(publish_pkt(topic, payload, qos=1, pkid=pkid))
    expect_puback(pub, pkid)


# ---- tests ------------------------------------------------------------------

def test_session_present_and_subscriptions(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000}).start()
    try:
        c, sp = connect_session(b.port, b"persist", clean=False)
        assert sp is False
        assert subscribe_code(c, 1, b"s/#", 1) == 1
        disconnect_clean(c)

        # Resume: session_present=1, subscription survives.
        c, sp = connect_session(b.port, b"persist", clean=False)
        assert sp is True
        pub, _ = connect_session(b.port, b"pub", clean=True)
        publish_qos1_acked(pub, b"s/x", b"hello", 1)
        p = expect_publish(c)
        assert p["qos"] == 1 and p["dup"] is False and p["topic"] == b"s/x".decode() and p["payload"] == b"hello", p
        send_puback(c, p["pkid"])
        disconnect_clean(c)

        # clean=1 connect with the same client id discards the persistent session (session_present=0).
        c, sp = connect_session(b.port, b"persist", clean=True)
        assert sp is False
        ping_ok(c)
        disconnect_clean(c)
        # The clean=1 session is not persisted.
        c, sp = connect_session(b.port, b"persist", clean=False)
        assert sp is False, "the clean=1 session must not leave a persistent session behind"
        # Old subscription was discarded: publish must not arrive.
        publish_qos1_acked(pub, b"s/x", b"again", 2)
        expect_no_publish(c)
        disconnect_clean(c)
        close_quiet(pub)
    finally:
        b.stop()


def test_offline_queue_qos1_fifo_and_window(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                               "TIO_MAX_INFLIGHT": 2}).start()
    try:
        c, sp = connect_session(b.port, b"off", clean=False)
        assert sp is False
        assert subscribe_code(c, 1, b"q/#", 1) == 1
        disconnect_clean(c)

        pub, _ = connect_session(b.port, b"pub", clean=True)
        publish_qos1_acked(pub, b"q/a", b"m1", 1)
        pub.sendall(publish_pkt(b"q/a", b"m0", qos=0))       # QoS 0: not queued
        publish_qos1_acked(pub, b"q/a", b"m2", 2)
        publish_qos1_acked(pub, b"other", b"no", 3)          # no matching subscription
        publish_qos1_acked(pub, b"q/b", b"m3", 4)

        # Reconnect: two in-flight slots fill with m1, m2; m3 waits for a PUBACK.
        c, sp = connect_session(b.port, b"off", clean=False)
        assert sp is True
        f1 = expect_publish(c)
        f2 = expect_publish(c)
        expect_no_publish(c, timeout=0.3)
        assert [(f["payload"], f["qos"], f["dup"]) for f in (f1, f2)] == \
               [(b"m1", 1, False), (b"m2", 1, False)], (f1, f2)
        assert f1["pkid"] != f2["pkid"] and f1["pkid"] and f2["pkid"]
        send_puback(c, f1["pkid"])
        f3 = expect_publish(c)
        assert f3["payload"] == b"m3" and f3["qos"] == 1 and f3["dup"] is False, f3
        expect_no_publish(c, timeout=0.3)
        send_puback(c, f2["pkid"])
        send_puback(c, f3["pkid"])
        ping_ok(c)
        close_quiet(c)
        close_quiet(pub)
    finally:
        b.stop()


def test_reconnect_retransmits_inflight_dup(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                               "TIO_MAX_INFLIGHT": 1}).start()
    try:
        c, _ = connect_session(b.port, b"rt", clean=False)
        assert subscribe_code(c, 1, b"r", 1) == 1
        pub, _ = connect_session(b.port, b"pub", clean=True)
        publish_qos1_acked(pub, b"r", b"p1", 9)
        f1 = expect_publish(c)
        assert f1["qos"] == 1 and f1["dup"] is False and f1["payload"] == b"p1", f1
        pid = f1["pkid"]
        # Window is full: p2 waits.
        publish_qos1_acked(pub, b"r", b"p2", 10)
        expect_no_publish(c, timeout=0.3)

        # Abrupt disconnect (no DISCONNECT): persistent session stays, will is not involved.
        c.close()
        time.sleep(0.25)

        c2, sp = connect_session(b.port, b"rt", clean=False)
        assert sp is True
        r1 = expect_publish(c2, timeout=1.5)
        assert r1["qos"] == 1 and r1["dup"] is True and r1["pkid"] == pid, (f1, r1)
        assert r1["payload"] == b"p1" and r1["topic"] == "r", r1
        expect_no_publish(c2, timeout=0.3)
        send_puback(c2, pid)
        r2 = expect_publish(c2, timeout=1.5)
        assert r2["qos"] == 1 and r2["dup"] is False and r2["payload"] == b"p2", r2
        send_puback(c2, r2["pkid"])
        expect_no_publish(c2, timeout=0.3)
        close_quiet(c2)
        close_quiet(pub)
    finally:
        b.stop()


def test_session_expiry(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 500, "TIO_RETRY_MS": 60000}).start()
    try:
        # Session that goes offline expires after 500 ms with all queued state.
        c, _ = connect_session(b.port, b"exp", clean=False)
        assert subscribe_code(c, 1, b"e/#", 1) == 1
        disconnect_clean(c)
        pub, _ = connect_session(b.port, b"pub", clean=True)
        publish_qos1_acked(pub, b"e/1", b"m1", 1)
        time.sleep(1.0)
        c, sp = connect_session(b.port, b"exp", clean=False)
        assert sp is False, "expired session must not be resumed"
        expect_no_publish(c, timeout=0.35)
        # Subscription is gone too.
        publish_qos1_acked(pub, b"e/1", b"m2", 2)
        expect_no_publish(c, timeout=0.35)
        disconnect_clean(c)

        # An online session does not expire; expiry counts from disconnect.
        c, _ = connect_session(b.port, b"inline", clean=False)
        assert subscribe_code(c, 1, b"i/#", 1) == 1
        time.sleep(0.8)  # longer than TIO_SESSION_EXPIRY_MS while connected
        ping_ok(c)
        publish_qos1_acked(pub, b"i/1", b"v1", 3)
        p = expect_publish(c)
        assert p["payload"] == b"v1", p
        send_puback(c, p["pkid"])
        disconnect_clean(c)
        # Reconnect well within 500 ms of disconnect: resumed.
        c, sp = connect_session(b.port, b"inline", clean=False)
        assert sp is True, "online time must not count toward session expiry"
        disconnect_clean(c)
        close_quiet(pub)
    finally:
        b.stop()


def test_offline_queue_byte_cap_drops_new(bin_path):
    # Topic "k" (1) + payload: QoS 1 frame bytes = 1 + varint(2+1+2+len(payload)) + 2+1+2+len(payload).
    # "aaaa": 11, "bbbb": 11, "cc": 9. Cap 20: aaaa fits (11), bbbb dropped (22>20), cc fits (20).
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                               "TIO_MAX_QUEUED_BYTES": 20}).start()
    try:
        c, _ = connect_session(b.port, b"cap", clean=False)
        assert subscribe_code(c, 1, b"k", 1) == 1
        disconnect_clean(c)
        pub, _ = connect_session(b.port, b"pub", clean=True)
        publish_qos1_acked(pub, b"k", b"aaaa", 1)
        publish_qos1_acked(pub, b"k", b"bbbb", 2)
        publish_qos1_acked(pub, b"k", b"cc", 3)

        c, sp = connect_session(b.port, b"cap", clean=False)
        assert sp is True
        f1 = expect_publish(c)
        f2 = expect_publish(c)
        expect_no_publish(c, timeout=0.35)
        assert [f["payload"] for f in (f1, f2)] == [b"aaaa", b"cc"], (f1, f2)
        send_puback(c, f1["pkid"])
        send_puback(c, f2["pkid"])
        close_quiet(c)
        close_quiet(pub)
    finally:
        b.stop()


def test_offline_session_cap_evicts_oldest(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                               "TIO_MAX_OFFLINE_SESSIONS": 1}).start()
    try:
        c1, _ = connect_session(b.port, b"o1", clean=False)
        assert subscribe_code(c1, 1, b"t1", 1) == 1
        disconnect_clean(c1)
        c2, _ = connect_session(b.port, b"o2", clean=False)
        assert subscribe_code(c2, 1, b"t2", 1) == 1
        disconnect_clean(c2)
        time.sleep(0.1)

        # o1 was the oldest offline session and got evicted when o2 went offline.
        c1, sp1 = connect_session(b.port, b"o1", clean=False)
        assert sp1 is False, "oldest offline session should have been evicted"
        pub, _ = connect_session(b.port, b"pub", clean=True)
        publish_qos1_acked(pub, b"t1", b"x", 1)
        expect_no_publish(c1, timeout=0.35)  # o1's subscription is gone

        # Keep o1 online so it is not an offline session when o2 resumes.
        c2, sp2 = connect_session(b.port, b"o2", clean=False)
        assert sp2 is True, "newest offline session must be kept"
        publish_qos1_acked(pub, b"t2", b"y", 2)
        p = expect_publish(c2)
        assert p["payload"] == b"y", p
        send_puback(c2, p["pkid"])
        close_quiet(c2)
        close_quiet(c1)
        close_quiet(pub)
    finally:
        b.stop()


def test_empty_offline_session_counts_toward_cap(bin_path):
    # Every offline clean=0 session counts toward TIO_MAX_OFFLINE_SESSIONS, even with no subscriptions.
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                               "TIO_MAX_OFFLINE_SESSIONS": 1}).start()
    try:
        c1, _ = connect_session(b.port, b"e1", clean=False)
        disconnect_clean(c1)  # empty offline session #1
        c2, _ = connect_session(b.port, b"e2", clean=False)
        disconnect_clean(c2)  # offline #2 > cap 1 -> evicts oldest (e1)
        time.sleep(0.1)

        c1, sp1 = connect_session(b.port, b"e1", clean=False)
        assert sp1 is False, "empty oldest offline session must also be evicted at the cap"
        c2, sp2 = connect_session(b.port, b"e2", clean=False)
        assert sp2 is True, "newest offline session must be kept"
        close_quiet(c1)
        close_quiet(c2)
    finally:
        b.stop()


def test_takeover_resumes_or_discards_persistent_session(bin_path):
    b = BrokerProc(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                               "TIO_MAX_INFLIGHT": 1}).start()
    try:
        c1, _ = connect_session(b.port, b"take", clean=False)
        assert subscribe_code(c1, 1, b"tk", 1) == 1
        pub, _ = connect_session(b.port, b"pub", clean=True)
        publish_qos1_acked(pub, b"tk", b"m1", 5)
        f1 = expect_publish(c1)
        assert f1["qos"] == 1 and f1["dup"] is False and f1["payload"] == b"m1", f1
        pid = f1["pkid"]  # deliberately not acked

        # Takeover with clean=0: old connection closed, session resumed, inflight retransmitted DUP=1.
        c1b, sp = connect_session(b.port, b"take", clean=False)
        assert sp is True, "active clean=0 session takeover must resume the session"
        expect_closed(c1, timeout=1.5)
        r1 = expect_publish(c1b, timeout=1.5)
        assert r1["qos"] == 1 and r1["dup"] is True and r1["pkid"] == pid and r1["payload"] == b"m1", (f1, r1)
        send_puback(c1b, pid)
        publish_qos1_acked(pub, b"tk", b"m2", 6)
        f2 = expect_publish(c1b, timeout=1.5)
        assert f2["qos"] == 1 and f2["dup"] is False and f2["payload"] == b"m2", f2
        send_puback(c1b, f2["pkid"])

        # Takeover with clean=1: session state discarded, session_present=0.
        c1c, sp = connect_session(b.port, b"take", clean=True)
        assert sp is False, "clean=1 takeover must discard the persistent session"
        expect_closed(c1b, timeout=1.5)
        publish_qos1_acked(pub, b"tk", b"m3", 7)
        expect_no_publish(c1c, timeout=0.35)  # subscription was discarded
        close_quiet(c1c)
        close_quiet(pub)
    finally:
        b.stop()


def test_invalid_session_env_fails_fast(bin_path):
    for name, val in [("TIO_SESSION_EXPIRY_MS", "abc"),
                      ("TIO_SESSION_EXPIRY_MS", "0"),
                      ("TIO_MAX_QUEUED_BYTES", "0"),
                      ("TIO_MAX_OFFLINE_SESSIONS", "x")]:
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        env = dict(os.environ)
        env["PORT"] = str(port)
        env[name] = val
        proc = subprocess.Popen([os.path.abspath(bin_path)], env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            out, _ = proc.communicate(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise AssertionError(f"{name}={val}: broker kept running")
        assert proc.returncode != 0, (name, val, proc.returncode, out)
        assert name.encode() in out, (name, val, out)


TESTS = [
    ("session_present and subscriptions", test_session_present_and_subscriptions),
    ("offline queue FIFO and window", test_offline_queue_qos1_fifo_and_window),
    ("reconnect retransmits inflight DUP", test_reconnect_retransmits_inflight_dup),
    ("session expiry", test_session_expiry),
    ("offline queue byte cap drops new", test_offline_queue_byte_cap_drops_new),
    ("offline session cap evicts oldest", test_offline_session_cap_evicts_oldest),
    ("empty offline session counts toward cap", test_empty_offline_session_counts_toward_cap),
    ("takeover resumes or discards", test_takeover_resumes_or_discards_persistent_session),
    ("invalid session env fails fast", test_invalid_session_env_fails_fast),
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
            print(f"ok: sessions/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: sessions/{name}: {type(e).__name__}: {e}")
    print(f"sessions: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
