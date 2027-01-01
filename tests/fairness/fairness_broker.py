#!/usr/bin/env python3
"""Gatekeeper acceptance test for P1f: pacing, backpressure and fairness.

Black-box over raw MQTT 3.1.1 sockets against ./tio.

Usage:
    python3 tests/fairness/fairness_broker.py [--bin ./tio]

Contract under test:
  - Outbox high-water backpressure: when a connection's pending output reaches the outbox
    high-water mark, the broker stops reading/processing more from that connection instead
    of letting its own replies overflow max_outbox and closing it. Once the client reads
    the replies, the broker resumes and every request is answered on the same connection.
  - Retained replay is paced in batches: a subscription matching many retained messages
    (total bytes far above max_outbox) is delivered completely while the client reads,
    without closing the subscriber; pacing obeys the same outbox high-water mark.
  - A flooding client sending a large pipelined stream does not starve another client's
    request/response (bounded latency sanity check).
"""
import argparse
import os
import socket
import subprocess
import sys
import tempfile
import threading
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
        fd, self.log_path = tempfile.mkstemp(prefix="fairness-tio-", suffix=".log")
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


def connect_pkt(cid, keepalive=60):
    body = field(b"MQTT") + bytes([4, 2]) + keepalive.to_bytes(2, "big") + field(cid)
    return pkt(0x10, body)


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def publish_pkt(topic, payload=b"", qos=0, retain=False, pkid=None):
    kind = 0x30 | (qos << 1) | (1 if retain else 0)
    body = field(topic)
    if qos > 0:
        assert pkid is not None
        body += pkid.to_bytes(2, "big")
    return pkt(kind, body + payload)


PINGREQ = b"\xc0\x00"
DISCONNECT = b"\xe0\x00"


def recv_packet(s, timeout=1.5):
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
        s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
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


def subscribe_ok(s, pkid, filt, qos=0):
    s.sendall(subscribe_pkt(pkid, filt, qos))
    st, kind, body = recv_packet(s)
    assert (st, kind) == ("pkt", 0x90) and body == pkid.to_bytes(2, "big") + bytes([qos]), (st, kind, body)


def publish_acked(s, topic, payload, pkid, retain=False):
    s.sendall(publish_pkt(topic, payload, qos=1, retain=retain, pkid=pkid))
    st, kind, body = recv_packet(s)
    assert (st, kind, body) == ("pkt", 0x40, pkid.to_bytes(2, "big")), (pkid, st, kind, body)


def ping_ok(s, timeout=1.5):
    s.sendall(PINGREQ)
    st, kind, body = recv_packet(s, timeout=timeout)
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


def parse_publish(kind, body):
    qos = (kind >> 1) & 3
    dup = bool(kind & 8)
    retain = bool(kind & 1)
    tlen = int.from_bytes(body[:2], "big")
    topic = body[2:2 + tlen].decode()
    rest = body[2 + tlen:]
    if qos > 0:
        pkid = int.from_bytes(rest[:2], "big")
        payload = rest[2:]
    else:
        pkid = None
        payload = rest
    return {"qos": qos, "dup": dup, "retain": retain, "topic": topic, "pkid": pkid, "payload": payload}


# ---- tests ------------------------------------------------------------------

def test_ping_flood_paced_not_closed(bin_path):
    # Small client receive buffer + 20000 pings (40 KiB of replies) with max_outbox=2048.
    # Without high-water pause-read, the broker keeps processing and overflows its outbox,
    # closing the connection with most replies unanswered. With pacing it stops reading while
    # the outbox is full and resumes as the client drains replies: all 20000 must be answered
    # on the same connection.
    b = BrokerProc(bin_path, {"TIO_MAX_OUTBOX": 2048}).start()
    try:
        c = socket.socket()
        c.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        c.settimeout(2.0)
        c.connect(("127.0.0.1", b.port))
        c.sendall(connect_pkt(b"flood"))
        st, kind, body = recv_packet(c)
        assert (st, kind, body) == ("pkt", 0x20, b"\x00\x00"), (st, kind, body)

        n = 20000
        def sender():
            sent = 0
            chunk = PINGREQ * 50
            try:
                while sent < n:
                    m = min(50, n - sent)
                    c.sendall(chunk[:2 * m])
                    sent += m
            except OSError:
                pass

        t = threading.Thread(target=sender, daemon=True)
        t.start()
        got = 0
        buf = b""
        eof = False
        deadline = time.time() + 12.0
        c.settimeout(0.5)
        while got < n and time.time() < deadline:
            try:
                chunk = c.recv(65536)
            except socket.timeout:
                continue
            except OSError:
                eof = True
                break
            if not chunk:
                eof = True
                break
            buf += chunk
            while len(buf) >= 2:
                assert buf[:2] == b"\xd0\x00", buf[:16]
                buf = buf[2:]
                got += 1
        assert not eof, f"connection closed after {got} of {n} PINGRESPs (outbox overflow)"
        assert got == n, f"expected {n} PINGRESPs, got {got}"
        t.join(timeout=3.0)
        c.settimeout(1.5)
        ping_ok(c)
        close_quiet(c)
    finally:
        b.stop()


def test_retained_replay_paced(bin_path):
    # 500 retained messages: replay total ~ 19.5 KiB, far over max_outbox (4096).
    # Paced replay must deliver all of them while the subscriber reads, without closing it.
    b = BrokerProc(bin_path, {"TIO_MAX_OUTBOX": 4096}).start()
    try:
        pub = connect_ok(b.port, b"pub")
        count = 500
        payload = b"x" * 30
        for i in range(count):
            publish_acked(pub, ("r/%03d" % i).encode(), payload, 1 + i, retain=True)
        close_quiet(pub)
        time.sleep(0.1)

        sub = connect_ok(b.port, b"sub")
        subscribe_ok(sub, 1, b"r/#", 0)
        seen = {}
        eof = False
        deadline = time.time() + 10.0
        idle_deadline = time.time() + 1.0
        while len(seen) < count and time.time() < deadline:
            st, kind, body = recv_packet(sub, timeout=min(0.5, max(0.05, idle_deadline - time.time())))
            if st == "timeout":
                if time.time() >= idle_deadline:
                    break
                continue
            if st == "closed":
                eof = True
                break
            assert (kind & 0xF0) == 0x30, (kind, body)
            p = parse_publish(kind, body)
            assert p["retain"] is True and p["qos"] == 0 and p["payload"] == payload, p
            seen[p["topic"]] = True
            idle_deadline = time.time() + 1.0

        assert not eof, f"subscriber was closed after {len(seen)} of {count} retained messages"
        assert len(seen) == count, f"got {len(seen)} of {count} retained messages"
        assert seen.get("r/000") and seen.get("r/499")
        ping_ok(sub)
        close_quiet(sub)
    finally:
        b.stop()


def test_flood_does_not_starve_victim(bin_path):
    b = BrokerProc(bin_path, {"TIO_MAX_OUTBOX": 65536}).start()
    try:
        flooder = connect_ok(b.port, b"flooder")
        # Flooder publishes to a topic it does not subscribe to: maximum parsing/routing work,
        # no self-echo filling its own outbox.
        big = publish_pkt(b"f/x", b"z" * 400, qos=0)
        stop = threading.Event()

        def flood():
            try:
                while not stop.is_set():
                    flooder.sendall(big * 64)  # ~25 KiB per write
            except OSError:
                pass

        t = threading.Thread(target=flood, daemon=True)
        t.start()
        victim = connect_ok(b.port, b"victim")
        subscribe_ok(victim, 1, b"v/#", 0)
        worst = 0.0
        try:
            for i in range(15):
                t0 = time.time()
                victim.sendall(publish_pkt(b"v/%d" % i, b"ok", qos=0))
                st, kind, body = recv_packet(victim, timeout=2.0)
                dt = time.time() - t0
                assert st == "pkt" and (kind & 0xF0) == 0x30, (i, st, kind, body)
                worst = max(worst, dt)
        finally:
            stop.set()
            t.join(timeout=2.0)
        assert worst < 1.5, f"victim roundtrip starved: worst {worst:.3f}s under flood"
        ping_ok(victim)
        close_quiet(victim)
        close_quiet(flooder)
    finally:
        b.stop()


TESTS = [
    ("ping flood paced, not closed", test_ping_flood_paced_not_closed),
    ("retained replay paced in batches", test_retained_replay_paced),
    ("flood does not starve victim", test_flood_does_not_starve_victim),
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
            print(f"ok: fairness/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: fairness/{name}: {type(e).__name__}: {e}")
    print(f"fairness: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
