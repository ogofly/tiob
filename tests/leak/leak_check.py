#!/usr/bin/env python3
"""Gatekeeper resource-leak gate: connections, file descriptors and RSS must return to baseline.

Starts ./tio, runs rounds of clients that connect/subscribe/publish (QoS 1 self-delivery)
and disconnect, then asserts:
  - broker is still alive and answers a fresh client;
  - open file descriptors return to the warmed-up baseline (no socket/session FD leak);
  - RSS does not keep climbing between rounds (bounded growth).

Usage:
    python3 tests/leak/leak_check.py [--bin ./tio] [--clients 150] [--rounds 3]
"""
import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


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
    return pkt(0x10, field(b"MQTT") + bytes([4, 2]) + (30).to_bytes(2, "big") + field(cid))


def recv_packet(s, timeout=2.0):
    s.settimeout(timeout)
    first = s.recv(1)
    if not first:
        return None
    kind = first[0]
    rem = 0
    mult = 1
    while True:
        b = s.recv(1)
        if not b:
            return None
        x = b[0]
        rem += (x & 127) * mult
        if not (x & 128):
            break
        mult *= 128
    body = b""
    while len(body) < rem:
        chunk = s.recv(rem - len(body))
        if not chunk:
            return None
        body += chunk
    return (kind, body)


def one_client(port, idx):
    s = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    try:
        s.sendall(connect_pkt(("lc-%d" % idx).encode()))
        assert recv_packet(s) == (0x20, b"\x00\x00")
        s.sendall(pkt(0x82, b"\x00\x01" + field(b"leak/t") + bytes([1])))
        assert recv_packet(s) == (0x90, b"\x00\x01\x01")
        s.sendall(pkt(0x32, field(b"leak/t") + b"\x00\x02" + b"payload"))
        # PUBACK for the publish, then the self-delivered QoS 1 PUBLISH.
        got = [recv_packet(s), recv_packet(s, timeout=3.0)]
        assert any(g and g[0] == 0x40 and g[1] == b"\x00\x02" for g in got), got
        pub = next(g for g in got if g and (g[0] & 0xF0) == 0x30)
        tl = int.from_bytes(pub[1][:2], "big")
        pid = int.from_bytes(pub[1][2 + tl:4 + tl], "big")
        s.sendall(pkt(0x40, pid.to_bytes(2, "big")))
        s.sendall(b"\xe0\x00")
    finally:
        s.close()


def probe_connect_close(port):
    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    s.close()


def fd_count(pid):
    proc_fd = "/proc/%d/fd" % pid
    if os.path.isdir(proc_fd):
        return len(os.listdir(proc_fd))
    out = subprocess.run(["lsof", "-p", str(pid)], capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError("cannot count FDs: " + out.stderr)
    return len([l for l in out.stdout.splitlines() if l.strip()]) - 1


def rss_kb(pid):
    out = subprocess.run(["ps", "-o", "rss=", "-p", str(pid)], capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError("cannot read RSS: " + out.stderr)
    return int(out.stdout.strip())


def healthy(port):
    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    try:
        s.sendall(connect_pkt(b"lc-health"))
        assert recv_packet(s) == (0x20, b"\x00\x00")
        s.sendall(b"\xc0\x00")
        assert recv_packet(s) == (0xD0, b"")
        s.sendall(b"\xe0\x00")
    finally:
        s.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--clients", type=int, default=150)
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--env", action="append", default=[], help="extra NAME=VALUE for the broker")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2

    port = free_port()
    env = dict(os.environ)
    env["PORT"] = str(port)
    for kv in args.env:
        k, v = kv.split("=", 1)
        env[k] = v
    fd, log_path = tempfile.mkstemp(prefix="leak-tio-", suffix=".log")
    log = os.fdopen(fd, "wb")
    proc = subprocess.Popen([os.path.abspath(args.bin)], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        end = time.time() + 4.0
        while time.time() < end:
            try:
                probe_connect_close(port)
                break
            except OSError:
                time.sleep(0.05)
        else:
            raise RuntimeError("broker did not listen")
        time.sleep(0.3)

        # Warm-up so allocator/buffers/sessions settle before taking the baseline.
        for i in range(30):
            one_client(port, -1 - i)
            probe_connect_close(port)
        time.sleep(0.8)
        assert proc.poll() is None, "broker exited during warm-up"
        fd_base = fd_count(proc.pid)
        rss_base = rss_kb(proc.pid)
        print(f"baseline: fd={fd_base} rss_kb={rss_base}")

        results = []
        for r in range(args.rounds):
            for i in range(args.clients):
                one_client(port, r * 100000 + i)
                if i % 5 == 4:
                    probe_connect_close(port)
            time.sleep(0.8)
            assert proc.poll() is None, "broker exited during round %d" % r
            fd_now = fd_count(proc.pid)
            rss_now = rss_kb(proc.pid)
            results.append((fd_now, rss_now))
            print(f"round {r + 1}: fd={fd_now} rss_kb={rss_now}")
            healthy(port)

        fd_last, rss_last = results[-1]
        fd_first, rss_first = results[0]
        failures = []
        if fd_last > fd_base + 2:
            failures.append(f"FD leak: baseline {fd_base}, after {fd_last}")
        if args.rounds >= 2 and fd_last > fd_first + 2:
            failures.append(f"FDs keep growing: round1 {fd_first}, last {fd_last}")
        # RSS may grow a little due to allocator behavior; it must not keep climbing linearly.
        rss_limit = rss_base + max(4096, rss_base // 2)
        if rss_last > rss_limit:
            failures.append(f"RSS too high: baseline {rss_base} KB, after {rss_last} KB (limit {rss_limit} KB)")
        if args.rounds >= 2 and rss_last > rss_first + max(2048, rss_first // 2):
            failures.append(f"RSS keeps growing: round1 {rss_first} KB, last {rss_last} KB")
        if failures:
            for f in failures:
                print("FAIL: " + f)
            return 1
        print("ok: leak check (fd back to baseline, RSS bounded, broker healthy)")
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
