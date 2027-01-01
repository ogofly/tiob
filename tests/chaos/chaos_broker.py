#!/usr/bin/env python3
"""Gatekeeper chaos tests (P2): TCP fragmentation, slow consumer, RST before PUBACK.

Uses Toxiproxy (toxiproxy-server on PATH) in front of ./tio and raw MQTT 3.1.1 clients.

Usage:
    python3 tests/chaos/chaos_broker.py [--bin ./tio] [--skip-e2e]

Scenarios:
  1. slicer_raw: 1-byte slices with delay in both directions; full CONNECT/SUBSCRIBE/
     PUBLISH QoS 2 handshake and ping still work through the proxy.
  2. slicer_e2e: the whole scripts/e2e.sh (17 checks) runs through a 1-byte slicer proxy.
  3. slow_consumer: subscriber behind a low-bandwidth toxic cannot keep up with a 200-message
     burst; it is disconnected by the broker's outbox cap while a fast subscriber receives
     all 200 messages and the broker stays healthy.
  4. reset_before_puback: clean=0 subscriber receives a QoS 1 PUBLISH, the connection is
     reset by a reset_peer toxic before its PUBACK reaches the broker; on reconnect the
     session resumes (session_present=1) and the broker retransmits the PUBLISH with DUP=1
     and the same packet id; PUBACK then completes normally.
"""
import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_port(port, timeout=4.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            c.close()
            return True
        except OSError:
            time.sleep(0.05)
    return False


class Proc:
    def __init__(self, name, argv, env=None):
        self.name = name
        self.argv = argv
        self.env = env
        fd, self.log_path = tempfile.mkstemp(prefix=f"chaos-{name}-", suffix=".log")
        self.log = os.fdopen(fd, "wb")
        env2 = dict(os.environ)
        if env:
            env2.update({k: str(v) for k, v in env.items()})
        self.proc = subprocess.Popen(argv, env=env2, stdout=self.log, stderr=subprocess.STDOUT)

    def stop(self):
        if self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        try:
            self.log.close()
        except OSError:
            pass
        try:
            os.unlink(self.log_path)
        except OSError:
            pass

    def tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-2000:].decode("utf-8", "replace")
        except OSError:
            return ""


def start_broker(bin_path, env_extra=None):
    port = free_port()
    env = dict(env_extra or {})
    env["PORT"] = str(port)
    p = Proc("tio", [os.path.abspath(bin_path)], env=env)
    if not wait_port(port):
        tail = p.tail()
        p.stop()
        raise RuntimeError("tio did not listen: " + tail)
    time.sleep(0.1)
    return p, port


class Toxiproxy:
    def __init__(self):
        self.api_port = free_port()
        self.base = "http://127.0.0.1:%d" % self.api_port
        self.proc = Proc("toxiproxy", ["toxiproxy-server", "-host", "127.0.0.1", "-port", str(self.api_port)])
        end = time.time() + 4.0
        while time.time() < end:
            try:
                self._req("GET", "/version")
                return
            except Exception:
                if self.proc.proc.poll() is not None:
                    raise RuntimeError("toxiproxy-server exited: " + self.proc.tail())
                time.sleep(0.05)
        raise RuntimeError("toxiproxy-server did not start: " + self.proc.tail())

    def _req(self, method, path, body=None):
        data = None if body is None else json.dumps(body).encode()
        req = urllib.request.Request(self.base + path, data=data, method=method,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=3) as resp:
            raw = resp.read()
            return json.loads(raw.decode()) if raw else None

    def create_proxy(self, name, upstream_port):
        listen_port = free_port()
        self._req("POST", "/proxies", {
            "name": name,
            "listen": "127.0.0.1:%d" % listen_port,
            "upstream": "127.0.0.1:%d" % upstream_port,
            "enabled": True,
        })
        if not wait_port(listen_port):
            raise RuntimeError("toxiproxy listen port did not open")
        return listen_port

    def add_toxic(self, proxy, name, typ, attributes, stream="downstream"):
        self._req("POST", "/proxies/%s/toxics" % proxy, {
            "name": name,
            "type": typ,
            "stream": stream,
            "attributes": attributes,
        })

    def remove_toxic(self, proxy, name):
        try:
            self._req("DELETE", "/proxies/%s/toxics/%s" % (proxy, name))
        except urllib.error.HTTPError:
            pass

    def remove_proxy(self, name):
        try:
            self._req("DELETE", "/proxies/%s" % name)
        except urllib.error.HTTPError:
            pass

    def stop(self):
        self.proc.stop()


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
    flags = (0x02 if clean else 0) | flags_extra
    return pkt(0x10, field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + field(cid) + extra)


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def publish_pkt(topic, payload=b"", qos=0, retain=False, dup=False, pkid=None):
    kind = 0x30 | (8 if dup else 0) | (qos << 1) | (1 if retain else 0)
    body = field(topic)
    if qos > 0:
        assert pkid is not None
        body += pkid.to_bytes(2, "big")
    return pkt(kind, body + payload)


def recv_packet(s, timeout=2.0):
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


def connect_client(port, cid, clean=True, flags_extra=0, extra=b"", timeout=3.0, rcvbuf=0):
    end = time.time() + timeout
    last = None
    while True:
        s = socket.socket()
        if rcvbuf:
            s.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
        s.settimeout(3.0)
        s.connect(("127.0.0.1", port))
        s.sendall(connect_pkt(cid, clean=clean, flags_extra=flags_extra, extra=extra))
        st, kind, body = recv_packet(s, timeout=1.0)
        if st == "pkt" and kind == 0x20 and len(body) == 2 and body[1] == 0:
            return s, bool(body[0] & 1)
        last = (st, kind, body)
        s.close()
        if time.time() >= end:
            raise AssertionError((cid, last))
        time.sleep(0.05)


def subscribe_code(s, pkid, filt, qos):
    s.sendall(subscribe_pkt(pkid, filt, qos))
    st, kind, body = recv_packet(s)
    assert (st, kind) == ("pkt", 0x90) and body[:2] == pkid.to_bytes(2, "big"), (filt, st, kind, body)
    return body[2]


def expect_kind(s, kind, body=None, timeout=2.0):
    st, k, b = recv_packet(s, timeout=timeout)
    assert st == "pkt" and k == kind, (hex(kind), st, k, b)
    if body is not None:
        assert b == body, (hex(kind), b, body)
    return b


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


def expect_publish(s, timeout=2.0):
    st, kind, body = recv_packet(s, timeout=timeout)
    assert st == "pkt", f"expected PUBLISH, got {st} {kind} {body}"
    assert (kind & 0xF0) == 0x30, (kind, body)
    return parse_publish(kind, body)


def expect_no_publish(s, timeout=0.35):
    st, kind, body = recv_packet(s, timeout=timeout)
    assert st == "timeout", f"unexpected frame/state: {st} {kind} {body}"


def inbound_qos2(pub, topic, payload, pkid):
    pub.sendall(publish_pkt(topic, payload, qos=2, pkid=pkid))
    expect_kind(pub, 0x50, pkid.to_bytes(2, "big"))
    pub.sendall(pkt(0x62, pkid.to_bytes(2, "big")))
    expect_kind(pub, 0x70, pkid.to_bytes(2, "big"))


def ping_ok(s, timeout=2.0):
    s.sendall(b"\xc0\x00")
    expect_kind(s, 0xD0, b"", timeout=timeout)


def close_quiet(s):
    try:
        s.sendall(b"\xe0\x00")
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


# ---- scenarios --------------------------------------------------------------

def scenario_slicer_raw(bin_path, tox):
    tio, port = start_broker(bin_path)
    try:
        lp = tox.create_proxy("slice_raw", port)
        # 1-byte slices with 50 microseconds between slices, both directions.
        tox.add_toxic("slice_raw", "slicer_down", "slicer",
                      {"average_size": 1, "size_variation": 0, "delay": 50}, stream="downstream")
        tox.add_toxic("slice_raw", "slicer_up", "slicer",
                      {"average_size": 1, "size_variation": 0, "delay": 50}, stream="upstream")
        sub, _ = connect_client(lp, b"sliced-sub")
        assert subscribe_code(sub, 1, b"sl/#", 2) == 2
        pub, _ = connect_client(lp, b"sliced-pub")
        inbound_qos2(pub, b"sl/x", b"payload-through-slicer", 5)
        f = expect_publish(sub, timeout=5.0)
        assert f["qos"] == 2 and f["payload"] == b"payload-through-slicer" and f["topic"] == "sl/x", f
        sub.sendall(pkt(0x50, f["pkid"].to_bytes(2, "big")))
        expect_kind(sub, 0x62, f["pkid"].to_bytes(2, "big"), timeout=5.0)
        sub.sendall(pkt(0x70, f["pkid"].to_bytes(2, "big")))
        ping_ok(sub, timeout=5.0)
        ping_ok(pub, timeout=5.0)
        close_quiet(sub)
        close_quiet(pub)
    finally:
        tox.remove_proxy("slice_raw")
        tio.stop()


def scenario_slicer_e2e(bin_path, tox):
    tio, port = start_broker(bin_path)
    try:
        lp = tox.create_proxy("slice_e2e", port)
        # 1-byte slices on the client->broker direction for the whole e2e suite (the e2e helper
        # scripts use simple blocking recv() on the downstream side, so slicing downstream is
        # covered by scenario_slicer_raw which uses a proper framing reader).
        tox.add_toxic("slice_e2e", "slicer_up", "slicer",
                      {"average_size": 1, "size_variation": 0, "delay": 0}, stream="upstream")
        env = dict(os.environ)
        env["HOST"] = "127.0.0.1"
        env["PORT"] = str(lp)
        root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
        r = subprocess.run(["sh", os.path.join(root, "scripts", "e2e.sh")], env=env,
                           capture_output=True, text=True, timeout=150)
        assert r.returncode == 0, "e2e through slicer failed:\n" + r.stdout[-3000:] + r.stderr[-1000:]
        assert "fail=0" in r.stdout
    finally:
        tox.remove_proxy("slice_e2e")
        tio.stop()


def rss_kb(pid):
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    return int(out.stdout.strip()) if out.returncode == 0 else -1


def scenario_slow_consumer(bin_path, tox):
    tio, port = start_broker(bin_path, {"TIO_MAX_OUTBOX": 8192, "TIO_MAX_STORED_BYTES": 262144})
    try:
        # Part A: Toxiproxy bandwidth toxic limits one subscriber to 4 KB/s; it must not slow
        # down a fast subscriber or the broker.
        lp = tox.create_proxy("slow", port)
        tox.add_toxic("slow", "bw_down", "bandwidth", {"rate": 4}, stream="downstream")
        slow, _ = connect_client(lp, b"slow-sub", rcvbuf=1024)
        assert subscribe_code(slow, 1, b"f/#", 0) == 0
        fast, _ = connect_client(port, b"fast-sub")
        assert subscribe_code(fast, 1, b"f/#", 0) == 0
        pub, _ = connect_client(port, b"pub")

        total_a = 300
        payload = b"z" * 1000
        fast_msgs = []
        fast_err = []

        def fast_reader():
            try:
                while len(fast_msgs) < total_a:
                    st, kind, body = recv_packet(fast, timeout=3.0)
                    if st != "pkt":
                        break
                    assert (kind & 0xF0) == 0x30, (kind, body)
                    fast_msgs.append(parse_publish(kind, body)["payload"])
            except Exception as e:  # noqa
                fast_err.append(repr(e))

        ft = threading.Thread(target=fast_reader, daemon=True)
        t0 = time.time()
        ft.start()
        for i in range(total_a):
            pub.sendall(publish_pkt(b"f/x", payload, qos=0))
            if i % 10 == 9:
                time.sleep(0.002)
        ft.join(timeout=6.0)
        elapsed = time.time() - t0
        assert not fast_err, fast_err
        assert len(fast_msgs) == total_a, f"fast subscriber got {len(fast_msgs)} of {total_a}"
        assert elapsed < 4.0, f"fast subscriber slowed by slow peer: {elapsed:.2f}s"
        # Slow subscriber behind 4 KB/s: within 1.5s it can only have received a few messages.
        slow_got = 0
        end = time.time() + 1.5
        while time.time() < end:
            st, kind, body = recv_packet(slow, timeout=0.2)
            if st == "pkt":
                slow_got += 1
        assert slow_got < total_a, f"bandwidth toxic ineffective: slow got {slow_got}"
        ping_ok(fast)
        ping_ok(pub)
        close_quiet(fast)
        close_quiet(pub)
        close_quiet(slow)
        tox.remove_proxy("slow")

        # Part B: a stalled consumer (small receive buffer, never reads) gets outpaced by a
        # 3000-message burst; the broker's outbox cap must stop queueing for it (bounded memory),
        # keep the fast subscriber whole, and the stalled connection must see far fewer than all
        # messages and then EOF once it drains its bounded buffers.
        fast2, _ = connect_client(port, b"fast2")
        assert subscribe_code(fast2, 1, b"g/#", 0) == 0
        stalled_sock = socket.socket()
        stalled_sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        stalled_sock.settimeout(3.0)
        stalled_sock.connect(("127.0.0.1", port))
        stalled_sock.sendall(connect_pkt(b"stalled"))
        st, kind, body = recv_packet(stalled_sock)
        assert (st, kind, body) == ("pkt", 0x20, b"\x00\x00")
        stalled_sock.sendall(subscribe_pkt(1, b"g/#", 0))
        st, kind, body = recv_packet(stalled_sock)
        assert (st, kind) == ("pkt", 0x90), (st, kind, body)
        pub2, _ = connect_client(port, b"pub2")

        total_b = 3000
        got_msgs = []
        errs = []

        def fast2_reader():
            try:
                while len(got_msgs) < total_b:
                    st, kind, body = recv_packet(fast2, timeout=5.0)
                    if st != "pkt":
                        break
                    assert (kind & 0xF0) == 0x30, (kind, body)
                    got_msgs.append(parse_publish(kind, body)["payload"])
            except Exception as e:  # noqa
                errs.append(repr(e))

        rss_before = rss_kb(tio.proc.pid)
        f2t = threading.Thread(target=fast2_reader, daemon=True)
        f2t.start()
        for i in range(total_b):
            pub2.sendall(publish_pkt(b"g/x", payload, qos=0))
            if i % 5 == 4:
                time.sleep(0.005)
        f2t.join(timeout=10.0)
        assert not errs, errs
        assert len(got_msgs) == total_b, f"fast2 subscriber got {len(got_msgs)} of {total_b}"
        time.sleep(0.2)
        rss_after = rss_kb(tio.proc.pid)
        assert rss_after >= 0 and rss_after < rss_before + 16384, (rss_before, rss_after)

        # Let the stalled client drain: it must get a bounded subset and then EOF.
        drained = 0
        stalled_closed = False
        end = time.time() + 8.0
        buf = b""
        while time.time() < end:
            st, kind, body = recv_packet(stalled_sock, timeout=0.5)
            if st == "closed":
                stalled_closed = True
                break
            if st == "timeout":
                continue
            assert (kind & 0xF0) == 0x30, (kind, body)
            drained += 1
        assert drained < total_b, f"stalled subscriber received the whole burst ({drained})"
        assert stalled_closed, f"stalled subscriber was not disconnected (got {drained} messages)"
        ping_ok(fast2)
        ping_ok(pub2)
        close_quiet(fast2)
        close_quiet(pub2)
        try:
            stalled_sock.close()
        except OSError:
            pass
    finally:
        tox.remove_proxy("slow")
        tio.stop()


def scenario_reset_before_puback(bin_path, tox):
    tio, port = start_broker(bin_path, {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
                                        "TIO_MAX_INFLIGHT": 1})
    try:
        lp = tox.create_proxy("reset", port)
        sub, sp = connect_client(lp, b"chq", clean=False)
        assert sp is False
        assert subscribe_code(sub, 1, b"c/#", 1) == 1
        pub, _ = connect_client(port, b"pub")
        pub.sendall(publish_pkt(b"c/x", b"m1", qos=1, pkid=5))
        expect_kind(pub, 0x40, b"\x00\x05")
        f1 = expect_publish(sub)
        assert f1["qos"] == 1 and f1["dup"] is False and f1["payload"] == b"m1" and f1["pkid"], f1
        pid = f1["pkid"]

        # Cut the TCP connection before the subscriber sends PUBACK.
        tox.add_toxic("reset", "cut_down", "reset_peer", {"timeout": 0}, stream="downstream")
        tox.add_toxic("reset", "cut_up", "reset_peer", {"timeout": 0}, stream="upstream")
        # Trigger the reset with a write (must not reach the broker as PUBACK).
        try:
            sub.sendall(b"\xc0\x00")
        except OSError:
            pass
        end = time.time() + 2.0
        got_reset = False
        while time.time() < end:
            st, kind, body = recv_packet(sub, timeout=0.4)
            if st == "closed":
                got_reset = True
                break
            if st == "timeout":
                try:
                    sub.sendall(b"\xc0\x00")
                except OSError:
                    got_reset = True
                    break
        try:
            sub.close()
        except OSError:
            pass
        assert got_reset, "reset_peer did not cut the subscriber connection"
        tox.remove_proxy("reset")
        time.sleep(0.2)

        # Reconnect directly: session_present=1, retransmitted PUBLISH DUP=1 same pid.
        sub2, sp2 = connect_client(port, b"chq", clean=False)
        assert sp2 is True, "clean=0 session was not preserved across TCP reset"
        r1 = expect_publish(sub2, timeout=2.0)
        assert r1["qos"] == 1 and r1["dup"] is True and r1["pkid"] == pid, (f1, r1)
        assert r1["payload"] == b"m1" and r1["topic"] == "c/x", r1
        sub2.sendall(pkt(0x40, pid.to_bytes(2, "big")))
        expect_no_publish(sub2, timeout=0.35)
        ping_ok(sub2)
        ping_ok(pub)
        close_quiet(sub2)
        close_quiet(pub)
    finally:
        tox.remove_proxy("reset")
        tio.stop()


SCENARIOS = [
    ("slicer raw mqtt", scenario_slicer_raw),
    ("slicer e2e", scenario_slicer_e2e),
    ("slow consumer disconnected", scenario_slow_consumer),
    ("reset before PUBACK retransmits DUP=1", scenario_reset_before_puback),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--skip-e2e", action="store_true")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    tox = Toxiproxy()
    failed = 0
    try:
        for name, fn in SCENARIOS:
            if args.skip_e2e and name == "slicer e2e":
                continue
            try:
                fn(args.bin, tox)
                print(f"ok: chaos/{name}")
            except Exception as e:
                failed += 1
                print(f"FAIL: chaos/{name}: {type(e).__name__}: {e}")
    finally:
        tox.stop()
    print(f"chaos: {len(SCENARIOS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
