#!/usr/bin/env python3
"""Smoke benchmark baseline for ./tio (not a competitive benchmark).

Usage: python3 tests/bench/smoke_bench.py [--bin ./tio]

Measures on this machine:
  - connect handshake rate (sequential and 100 concurrent connections)
  - QoS 1 throughput (100-byte payload, one publisher / one subscriber, 20 in flight)
  - resident memory (RSS) of the broker process
Prints a small summary; numbers are recorded in docs/perf-baseline.md.
"""
import argparse
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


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


def connect_pkt(cid):
    return pkt(0x10, field(b"MQTT") + bytes([4, 2]) + (60).to_bytes(2, "big") + field(cid))


class Client:
    def __init__(self, port, cid, timeout=10.0):
        self.s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.s.settimeout(timeout)
        self.buf = bytearray()
        self.s.sendall(connect_pkt(cid))
        k, b = self.read_packet()
        assert (k, b) == (0x20, b"\x00\x00"), (k, b)

    def read_packet(self):
        while True:
            if len(self.buf) >= 2:
                mult = 1
                rem = 0
                idx = 1
                ok = False
                while idx < len(self.buf):
                    x = self.buf[idx]
                    rem += (x & 127) * mult
                    idx += 1
                    if not (x & 128):
                        ok = True
                        break
                    mult *= 128
                    if idx > 5:
                        raise RuntimeError("bad varint")
                if ok and len(self.buf) >= idx + rem:
                    kind = self.buf[0]
                    body = bytes(self.buf[idx:idx + rem])
                    del self.buf[:idx + rem]
                    return kind, body
            chunk = self.s.recv(65536)
            if not chunk:
                raise RuntimeError("closed")
            self.buf += chunk

    def subscribe(self, pkid, filt, qos):
        self.s.sendall(pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos])))
        k, b = self.read_packet()
        assert k == 0x90 and b == pkid.to_bytes(2, "big") + bytes([qos]), (k, b)

    def close(self):
        try:
            self.s.sendall(b"\xe0\x00")
        except OSError:
            pass
        try:
            self.s.close()
        except OSError:
            pass


def rss_kb(pid):
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    return int(out.stdout.strip())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    port = free_port()
    env = dict(os.environ)
    env["PORT"] = str(port)
    fd, log_path = tempfile.mkstemp(prefix="bench-tio-", suffix=".log")
    log = os.fdopen(fd, "wb")
    proc = subprocess.Popen([os.path.abspath(args.bin)], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        end = time.time() + 4
        while time.time() < end:
            try:
                c = socket.create_connection(("127.0.0.1", port), timeout=0.2)
                c.close()
                break
            except OSError:
                time.sleep(0.05)
        time.sleep(0.2)

        # 1) sequential connect+disconnect
        n = 300
        t0 = time.perf_counter()
        for i in range(n):
            c = Client(port, ("seq-%d" % i).encode())
            c.close()
        dt = time.perf_counter() - t0
        print(f"sequential connect+disconnect: {n / dt:.0f} conn/s ({n} in {dt:.2f}s)")

        # 2) concurrent connections (100)
        n = 100
        errs = []

        def worker(i):
            try:
                c = Client(port, ("par-%d" % i).encode())
                c.close()
            except Exception as e:  # noqa
                errs.append(repr(e))

        t0 = time.perf_counter()
        ts = [threading.Thread(target=worker, args=(i,)) for i in range(n)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        dt = time.perf_counter() - t0
        assert not errs, errs
        print(f"concurrent connect+disconnect (100 threads): {n / dt:.0f} conn/s ({dt:.2f}s)")

        # 3) QoS 1 throughput: publisher (window 20) -> subscriber, 100-byte payload
        total = 2000
        payload = b"x" * 100
        topic = b"bench/q1"
        sub = Client(port, b"bench-sub")
        sub.subscribe(1, b"bench/#", 1)
        pub = Client(port, b"bench-pub")
        got = [0]
        recv_err = []

        def sub_loop():
            try:
                while got[0] < total:
                    k, b = sub.read_packet()
                    if (k & 0xF0) == 0x30:
                        tl = int.from_bytes(b[:2], "big")
                        pid = int.from_bytes(b[2 + tl:4 + tl], "big")
                        sub.s.sendall(pkt(0x40, pid.to_bytes(2, "big")))
                        got[0] += 1
            except Exception as e:  # noqa
                recv_err.append(repr(e))

        rt = threading.Thread(target=sub_loop, daemon=True)
        rt.start()
        window = 20
        sent = 0
        acked = 0
        t0 = time.perf_counter()
        while acked < total:
            while sent < total and sent - acked < window:
                sent += 1
                pub.s.sendall(pkt(0x32, field(topic) + (sent & 0xFFFF or 1).to_bytes(2, "big") + payload))
            k, b = pub.read_packet()
            assert k == 0x40, (k, b)
            acked += 1
        rt.join(timeout=10)
        dt = time.perf_counter() - t0
        assert not recv_err, recv_err
        assert got[0] == total, got[0]
        print(f"qos1 pub/sub throughput (100B, window 20): {total / dt:.0f} msg/s ({total} in {dt:.2f}s)")
        sub.close()
        pub.close()

        # 4) memory
        time.sleep(0.3)
        print(f"broker RSS after benchmark: {rss_kb(proc.pid)} KB")
        return 0
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        try:
            log.close()
        except OSError:
            pass
        try:
            os.unlink(log_path)
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())
