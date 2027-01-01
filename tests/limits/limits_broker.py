#!/usr/bin/env python3
"""Gatekeeper acceptance test for P1b limits and memory accounting.

Starts ./tio with limit overrides from the environment (TIO_MAX_*), then checks
black-box behavior over raw MQTT 3.1.1 sockets.

Usage:
    python3 tests/limits/limits_broker.py [--bin ./tio]

Limits contract under test (see docs/mqtt-broker-plan.md P1b):
  TIO_MAX_SESSIONS        live sessions; a new connection over the cap is closed without CONNACK
  TIO_MAX_SUBSCRIPTIONS   total active subscription filters; new filter over the cap gets SUBACK 0x80
  TIO_MAX_RETAINED        retained topics (count); over the cap a new/updated retained is not stored
  TIO_MAX_RETAINED_BYTES  bytes(topic)+bytes(payload) across retained; over the cap not stored
  TIO_MAX_STORED_BYTES    accounted bytes = client ids + subscription filter bytes + retained bytes
                          + outbox len + inflight_out (inbox is bounded per session by TIO_MAX_INBOX);
                          new filter over cap -> 0x80, new/updated retained over cap -> not stored,
                          routed PUBLISH that would exceed it closes that receiving session
                          without appending (control replies are bounded by max_outbox only)
  TIO_MAX_PACKET / TIO_MAX_OUTBOX / TIO_MAX_INBOX override the existing per-packet/per-session caps
"""
import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time


# ---- broker process ---------------------------------------------------------

class BrokerProc:
    def __init__(self, bin_path, env_extra):
        self.bin_path = bin_path
        self.env_extra = env_extra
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
        fd, self.log_path = tempfile.mkstemp(prefix="limits-tio-", suffix=".log")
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


def connect_pkt(cid, flags=0x02, keepalive=60):
    body = field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + field(cid)
    return pkt(0x10, body)


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def unsubscribe_pkt(pkid, filt):
    return pkt(0xA2, pkid.to_bytes(2, "big") + field(filt))


def publish_pkt(topic, payload=b"", retain=False):
    return pkt(0x31 if retain else 0x30, field(topic) + payload)


def open_socket(port):
    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    return s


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


def connect_ok(port, cid):
    end = time.time() + 1.5
    last = None
    while True:
        s = open_socket(port)
        s.sendall(connect_pkt(cid))
        st, kind, body = recv_packet(s, timeout=0.5)
        if (st, kind, body) == ("pkt", 0x20, b"\x00\x00"):
            return s
        last = (st, kind, body)
        s.close()
        if time.time() >= end:
            break
        time.sleep(0.05)
    raise AssertionError((cid, last))


def subscribe_code(s, pkid, filt):
    s.sendall(subscribe_pkt(pkid, filt))
    st, kind, body = recv_packet(s)
    assert (st, kind) == ("pkt", 0x90), (filt, st, kind, body)
    assert body[:2] == pkid.to_bytes(2, "big"), (filt, body)
    return body[2]


def collect_publishes(s, idle=0.35, max_n=10):
    out = []
    while len(out) < max_n:
        st, kind, body = recv_packet(s, timeout=idle)
        if st != "pkt":
            break
        assert kind is not None and (kind & 0xF0) == 0x30, (kind, body)
        tlen = int.from_bytes(body[:2], "big")
        topic = body[2:2 + tlen].decode()
        payload = body[2 + tlen:]
        out.append((topic, payload, bool(kind & 1)))
    return out


def close_quiet(s):
    try:
        s.sendall(b"\xe0\x00")
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


def wait_until(fn, timeout=2.0, interval=0.05):
    end = time.time() + timeout
    while time.time() < end:
        if fn():
            return True
        time.sleep(interval)
    return False


# ---- tests ------------------------------------------------------------------

def test_max_sessions(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_SESSIONS": 2}).start()
    try:
        c1 = connect_ok(b.port, b"c1")
        c2 = connect_ok(b.port, b"c2")
        c3 = open_socket(b.port)
        c3.sendall(connect_pkt(b"c3"))
        st, _, _ = recv_packet(c3)
        assert st == "closed", f"third session over cap must be closed without CONNACK, got {st}"
        c3.close()

        # Closing one session frees a slot for a new connection.
        close_quiet(c1)

        def can_connect():
            s = open_socket(b.port)
            s.sendall(connect_pkt(b"c4"))
            st, kind, body = recv_packet(s, timeout=0.4)
            if (st, kind, body) == ("pkt", 0x20, b"\x00\x00"):
                return s
            s.close()
            return None

        c4 = None
        end = time.time() + 2.0
        while time.time() < end and c4 is None:
            c4 = can_connect()
            if c4 is None:
                time.sleep(0.05)
        assert c4 is not None, "slot was not released after a session closed"
        c4.close()
        close_quiet(c2)
    finally:
        b.stop()


def test_max_subscriptions(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_SUBSCRIPTIONS": 3}).start()
    try:
        c1 = connect_ok(b.port, b"c1")
        c2 = connect_ok(b.port, b"c2")
        assert subscribe_code(c1, 1, b"a") == 0
        assert subscribe_code(c1, 2, b"b") == 0
        assert subscribe_code(c2, 3, b"c") == 0
        # 4th distinct filter over the global cap is refused per entry, connection stays up.
        assert subscribe_code(c1, 4, b"d") == 0x80
        # Re-subscribing to an existing filter is not a new subscription.
        assert subscribe_code(c1, 5, b"a") == 0
        # Unsubscribe frees a slot.
        c2.sendall(unsubscribe_pkt(6, b"c"))
        st, kind, body = recv_packet(c2)
        assert (st, kind, body) == ("pkt", 0xB0, b"\x00\x06")
        assert subscribe_code(c1, 7, b"d") == 0
        # The admitted filter really routes.
        c2.sendall(publish_pkt(b"d", b"yes"))
        pubs = collect_publishes(c1, idle=0.4, max_n=1)
        assert pubs and pubs[0][:2] == ("d", b"yes"), pubs
        c1.close()
        c2.close()
    finally:
        b.stop()


def test_retained_limits(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_RETAINED": 2, "TIO_MAX_RETAINED_BYTES": 16}).start()
    try:
        p = connect_ok(b.port, b"p")
        # t1: 2+1=3 bytes, t2: 2+6=8 bytes -> 2 retained, 11 bytes.
        p.sendall(publish_pkt(b"t1", b"1", retain=True))
        p.sendall(publish_pkt(b"t2", b"222222", retain=True))
        # Count cap: t3 would be a third retained topic -> not stored.
        p.sendall(publish_pkt(b"t3", b"3", retain=True))
        # Replace existing t1 (2+5=7 bytes): 11-3+7=15 <= 16, count unchanged -> stored.
        p.sendall(publish_pkt(b"t1", b"newer", retain=True))
        time.sleep(0.2)

        s = connect_ok(b.port, b"s")
        assert subscribe_code(s, 1, b"#") == 0
        pubs = collect_publishes(s)
        got = {(t, p) for t, p, r in pubs}
        assert got == {("t1", b"newer"), ("t2", b"222222")}, pubs
        assert all(r for _, _, r in pubs), pubs
        close_quiet(s)

        # Replacing t1 with 2+10=12 bytes would make 8+12=20 > 16 bytes -> keep the old value.
        p.sendall(publish_pkt(b"t1", b"0123456789", retain=True))
        time.sleep(0.2)
        s2 = connect_ok(b.port, b"s2")
        assert subscribe_code(s2, 1, b"t1") == 0
        pubs2 = collect_publishes(s2)
        assert {(t, p) for t, p, _ in pubs2} == {("t1", b"newer")}, pubs2
        close_quiet(s2)

        # Clearing t1 (empty retained payload) always works and frees bytes and count.
        p.sendall(publish_pkt(b"t1", b"", retain=True))
        time.sleep(0.2)
        p.sendall(publish_pkt(b"t3", b"3", retain=True))
        time.sleep(0.2)
        s3 = connect_ok(b.port, b"s3")
        assert subscribe_code(s3, 1, b"#") == 0
        pubs3 = collect_publishes(s3)
        assert {(t, p) for t, p, _ in pubs3} == {("t2", b"222222"), ("t3", b"3")}, pubs3
        close_quiet(s3)
        close_quiet(p)
    finally:
        b.stop()


def test_stored_bytes_accounting(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_STORED_BYTES": 11}).start()
    try:
        # c1: 2 bytes; "abcd": 4 (total 6); "efgh": 4 (total 10); "ij": 2 (total 12 > 11) -> 0x80.
        c1 = connect_ok(b.port, b"c1")
        assert subscribe_code(c1, 1, b"abcd") == 0
        assert subscribe_code(c1, 2, b"efgh") == 0
        assert subscribe_code(c1, 3, b"ij") == 0x80
        # Duplicate does not grow accounting.
        assert subscribe_code(c1, 4, b"abcd") == 0
        # Unsubscribe frees 4 -> 6, so "ij" (2) fits again.
        c1.sendall(unsubscribe_pkt(5, b"efgh"))
        st, kind, body = recv_packet(c1)
        assert (st, kind, body) == ("pkt", 0xB0, b"\x00\x05")
        assert subscribe_code(c1, 6, b"ij") == 0
        close_quiet(c1)
        time.sleep(0.2)

        # All accounting is released when a session closes: "cx" 2 + "1234567890" 10 = 12 > 11,
        # while "cx" 2 + "123456789" 9 = 11 fits.
        c2 = connect_ok(b.port, b"cx")
        assert subscribe_code(c2, 1, b"1234567890") == 0x80
        assert subscribe_code(c2, 2, b"123456789") == 0
        close_quiet(c2)

        # Retained bytes count against the same cap: p (1) + retained "t"/"abc" (1+3) = 5,
        # then another retained "tt"/"zz" (2+2) would be 9 <= 11 (stored), a third one
        # "x"/"1234" (1+4) would be 14 > 11 (not stored).
        p = connect_ok(b.port, b"p")
        p.sendall(publish_pkt(b"t", b"abc", retain=True))
        p.sendall(publish_pkt(b"tt", b"zz", retain=True))
        p.sendall(publish_pkt(b"x", b"1234", retain=True))
        time.sleep(0.2)
        s = connect_ok(b.port, b"s")
        assert subscribe_code(s, 1, b"#") == 0
        pubs = {(t, pl) for t, pl, _ in collect_publishes(s)}
        assert pubs == {("t", b"abc"), ("tt", b"zz")}, pubs
        close_quiet(s)

        # A routed PUBLISH that would push the subscriber over max_stored_bytes closes it.
        # Stored now: p(1) + retained t(4)+tt(4) = 9. Subscriber "q" 1 + filter "z" 1 = 11/11.
        # "z" matches no retained topic, so no replay frame is pending before the live publish.
        q = connect_ok(b.port, b"q")
        assert subscribe_code(q, 1, b"z") == 0
        # Live publish on "z" with a 5-byte payload would add a 10-byte frame (> 11) -> q closes.
        p.sendall(publish_pkt(b"z", b"hello"))
        st, _, _ = recv_packet(q, timeout=2.0)
        assert st == "closed", f"subscriber over max_stored_bytes must close, got {st}"
        q.close()
        # Publisher stays healthy.
        p.sendall(b"\xc0\x00")
        st, kind, body = recv_packet(p)
        assert (st, kind, body) == ("pkt", 0xD0, b""), (st, kind, body)
        close_quiet(p)
    finally:
        b.stop()


def test_retained_replay_exempt_from_stored_cap(bin_path):
    # max_stored_bytes is exactly full after the filter is admitted (p 1 + retained 4 + s 1 + filter 1 = 7).
    # Retained replay is part of the SUBSCRIBE response: bounded by max_outbox, not rejected by stored cap.
    b = BrokerProc(bin_path, {"TIO_MAX_STORED_BYTES": 7}).start()
    try:
        p = connect_ok(b.port, b"p")
        p.sendall(publish_pkt(b"t", b"abc", retain=True))
        time.sleep(0.1)
        s = connect_ok(b.port, b"s")
        assert subscribe_code(s, 3, b"t") == 0
        pubs = collect_publishes(s)
        assert pubs == [("t", b"abc", True)], pubs
        # Session is still alive and accounts back to the retained + ids + filter (7) after the replay drained.
        s.sendall(b"\xc0\x00")
        st, kind, body = recv_packet(s)
        assert (st, kind, body) == ("pkt", 0xD0, b""), (st, kind, body)
        close_quiet(s)
        close_quiet(p)
    finally:
        b.stop()


def test_packet_and_inbox_env_caps(bin_path):
    # TIO_MAX_INBOX overrides the per-session inbox cap (partial packet over it closes).
    b = BrokerProc(bin_path, {"TIO_MAX_INBOX": 16}).start()
    try:
        c = connect_ok(b.port, b"ib")
        c.sendall(b"\x30\x80\x80\x40")  # declares 1048576 body bytes (valid remaining length)
        c.sendall(b"a" * 20)                # inbox 24 > 16 -> close
        st, _, _ = recv_packet(c, timeout=2.0)
        assert st == "closed", f"inbox over TIO_MAX_INBOX must close, got {st}"
        c.close()
    finally:
        b.stop()

    # TIO_MAX_PACKET overrides the largest accepted remaining length.
    b = BrokerProc(bin_path, {"TIO_MAX_PACKET": 32}).start()
    try:
        c = connect_ok(b.port, b"pk")
        c.sendall(b"\x30\x28" + b"a" * 40)  # remaining length 40 > 32 -> close
        st, _, _ = recv_packet(c, timeout=2.0)
        assert st == "closed", f"packet over TIO_MAX_PACKET must close, got {st}"
        c.close()
    finally:
        b.stop()


def test_invalid_env_fails_fast(bin_path):
    for name, value in [("TIO_MAX_SESSIONS", "abc"), ("TIO_MAX_STORED_BYTES", "0")]:
        env = dict(os.environ)
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        env["PORT"] = str(port)
        env[name] = value
        proc = subprocess.Popen([os.path.abspath(bin_path)], env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            out, _ = proc.communicate(timeout=3)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise AssertionError(f"{name}={value}: broker kept running instead of failing fast")
        assert proc.returncode != 0, (name, value, proc.returncode, out)
        assert name.encode() in out, (name, value, out)


TESTS = [
    ("max_sessions", test_max_sessions),
    ("max_subscriptions", test_max_subscriptions),
    ("retained limits", test_retained_limits),
    ("stored bytes accounting", test_stored_bytes_accounting),
    ("retained replay exempt from stored cap", test_retained_replay_exempt_from_stored_cap),
    ("packet and inbox env caps", test_packet_and_inbox_env_caps),
    ("invalid env fails fast", test_invalid_env_fails_fast),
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
            print(f"ok: limits/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: limits/{name}: {type(e).__name__}: {e}")
    print(f"limits: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
