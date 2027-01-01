#!/usr/bin/env python3
"""P6 scale & soak verification: many concurrent connections, QoS 0 fan-out and
mixed reconnect churn under load, with FD/memory bounds and post-test health.

Usage:
    python3 tests/soak/scale_soak.py [--bin ./tio] [--conns 1000] [--fanout 10]
                                     [--soak-seconds 30] [--threads 40] [--skip-soak]

Checks (all black-box over raw MQTT 3.1.1 sockets):
  1. connection scale: `--conns` simultaneous connections get CONNACK 0x00,
     broker stays responsive, RSS is bounded, FD count tracks sockets.
  2. fan-out: all connections subscribe to one topic; one publisher sends
     `--fanout` QoS 0 messages; every subscriber receives all of them in order.
  3. cleanup: after clean disconnect FD count returns to baseline.
  4. soak: mixed publish/subscribe/reconnect/unsubscribe churn for
     `--soak-seconds`; broker stays alive and responsive, FD upper bound holds,
     RSS stays bounded, totals are reported.
"""
import argparse
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time


# ---- raw MQTT 3.1.1 helpers -------------------------------------------------

def field(b):
    if isinstance(b, str):
        b = b.encode()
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


def connect_pkt(cid, clean=True, keepalive=300):
    return pkt(0x10, field(b"MQTT") + bytes([4, 2 if clean else 0]) + keepalive.to_bytes(2, "big") + field(cid))


def subscribe_pkt(pkid, filt, qos=0):
    body = pkid.to_bytes(2, "big") + field(filt) + bytes([qos])
    return pkt(0x82, body)


def unsubscribe_pkt(pkid, filt):
    return pkt(0xA2, pkid.to_bytes(2, "big") + field(filt))


def publish_qos0_pkt(topic, payload, retain=False):
    return pkt(0x31 if retain else 0x30, field(topic) + payload)


def publish_qos1_pkt(topic, payload, pkid, retain=False):
    kind = 0x32 | (1 if retain else 0)
    return pkt(kind, field(topic) + pkid.to_bytes(2, "big") + payload)


def read_exact(s, n):
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("unexpected EOF")
        buf += chunk
    return buf


def read_packet(s):
    first = read_exact(s, 1)[0]
    mult = 1
    rem = 0
    while True:
        b = read_exact(s, 1)[0]
        rem += (b & 127) * mult
        if not (b & 128):
            break
        mult *= 128
    body = read_exact(s, rem) if rem else b""
    return first, body


def open_client(port, cid, clean=True, timeout=15.0, expect_present=None):
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    s.settimeout(timeout)
    s.sendall(connect_pkt(cid, clean=clean))
    k, b = read_packet(s)
    assert k == 0x20 and b in (b"\x00\x00", b"\x01\x00"), f"CONNACK {k:#x} {b!r} for {cid!r}"
    present = bool(b[0] & 1)
    if expect_present is not None:
        assert present == expect_present, f"session_present={present} for {cid!r}, expected {expect_present}"
    return s


def disconnect(s):
    try:
        s.sendall(b"\xe0\x00")
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


def close_quiet(s):
    try:
        s.close()
    except OSError:
        pass


def parse_publish(kind, body):
    qos = (kind >> 1) & 3
    tlen = int.from_bytes(body[:2], "big")
    topic = body[2:2 + tlen].decode()
    rest = body[2 + tlen:]
    if qos > 0:
        return {"qos": qos, "topic": topic, "pkid": int.from_bytes(rest[:2], "big"), "payload": rest[2:]}
    return {"qos": 0, "topic": topic, "pkid": None, "payload": rest}


# ---- process/resource helpers ----------------------------------------------

def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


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


def wait_fd_at_most(pid, limit, timeout=8.0):
    end = time.time() + timeout
    last = None
    while True:
        last = fd_count(pid)
        if last <= limit:
            return last
        if time.time() >= end:
            raise AssertionError(f"FD count {last} did not drop to <= {limit}")
        time.sleep(0.2)


class Broker:
    def __init__(self, bin_path, env_extra=None):
        self.bin_path = bin_path
        self.env_extra = env_extra or {}
        self.proc = None
        self.port = None
        self.log_path = None
        self.log_file = None

    def start(self):
        self.port = free_port()
        env = dict(os.environ)
        env["PORT"] = str(self.port)
        for k, v in self.env_extra.items():
            env[k] = str(v)
        fd, self.log_path = tempfile.mkstemp(prefix="soak-tio-", suffix=".log")
        self.log_file = os.fdopen(fd, "wb")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=self.log_file, stderr=subprocess.STDOUT)
        end = time.time() + 6.0
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError("broker exited: " + self.tail())
            try:
                c = socket.create_connection(("127.0.0.1", self.port), timeout=0.2)
                c.close()
                time.sleep(0.15)
                return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("broker did not listen")

    def tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-2000:].decode("utf-8", "replace")
        except OSError:
            return ""

    def alive(self):
        return self.proc.poll() is None

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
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


# ---- tests ------------------------------------------------------------------

def probe_healthy(port):
    s = open_client(port, b"soak-probe", timeout=5.0)
    try:
        s.sendall(b"\xc0\x00")
        k, b = read_packet(s)
        assert (k, b) == (0xD0, b""), (k, b)
    finally:
        disconnect(s)


def run_scale(args):
    b = Broker(args.bin, {
        "TIO_MAX_SESSIONS": max(10000, args.conns + 200),
        "TIO_MAX_SUBSCRIPTIONS": args.conns + 1000,
        "TIO_MAX_OFFLINE_SESSIONS": 10000,
    }).start()
    try:
        base_fd = fd_count(b.proc.pid)
        time.sleep(0.2)
        base_fd = fd_count(b.proc.pid)
        print(f"baseline: fd={base_fd} rss_kb={rss_kb(b.proc.pid)}")

        # 1) connection scale
        t0 = time.time()
        conns = []
        for i in range(args.conns):
            s = open_client(b.port, ("s-%d" % i).encode(), clean=True, timeout=20.0)
            conns.append(s)
        dt = time.time() - t0
        rss_conns = rss_kb(b.proc.pid)
        fd_conns = fd_count(b.proc.pid)
        print(f"connections: {args.conns} in {dt:.2f}s ({args.conns / dt:.0f} conn/s), "
              f"fd={fd_conns}, rss_kb={rss_conns}")
        assert rss_conns < 512 * 1024, f"RSS too high with {args.conns} connections: {rss_conns} KB"
        assert fd_conns <= base_fd + args.conns + 4, (base_fd, fd_conns, args.conns)
        probe_healthy(b.port)

        # 2) subscribe all + fan-out
        t0 = time.time()
        for i, s in enumerate(conns):
            s.sendall(subscribe_pkt(1, b"scale/fan", 0))
            k, body = read_packet(s)
            assert k == 0x90 and body == b"\x00\x01\x00", (i, k, body)
        t_sub = time.time() - t0
        print(f"subscribe all: {args.conns} in {t_sub:.2f}s")

        msgs = args.fanout
        pub = open_client(b.port, b"scale-pub")
        payloads = [("m%04d" % i).encode() for i in range(msgs)]
        t0 = time.time()
        for p in payloads:
            pub.sendall(publish_qos0_pkt("scale/fan", p))
        got_last = time.time()
        for i, s in enumerate(conns):
            for j in range(msgs):
                k, body = read_packet(s)
                assert (k & 0xF0) == 0x30, (i, j, k, body)
                m = parse_publish(k, body)
                assert m["topic"] == "scale/fan" and m["payload"] == payloads[j], (i, j, m)
        dt = time.time() - t0
        total_deliveries = args.conns * msgs
        rss_fan = rss_kb(b.proc.pid)
        print(f"fanout: {msgs} msgs x {args.conns} subscribers = {total_deliveries} deliveries "
              f"in {dt:.2f}s ({total_deliveries / dt:.0f} msg/s), rss_kb={rss_fan}")
        assert b.alive()
        assert rss_fan < 512 * 1024, f"RSS too high after fanout: {rss_fan} KB"
        probe_healthy(b.port)
        disconnect(pub)

        # 3) cleanup returns FDs to baseline
        for s in conns:
            disconnect(s)
        conns = []
        final_fd = wait_fd_at_most(b.proc.pid, base_fd + 2, timeout=10.0)
        rss_after = rss_kb(b.proc.pid)
        print(f"cleanup: fd={final_fd} (baseline {base_fd}), rss_kb={rss_after}")
        probe_healthy(b.port)

        # 4) soak
        if args.soak_seconds > 0:
            run_soak(b, args.threads, args.soak_seconds)
    finally:
        b.stop()


def run_soak(b, threads, seconds):
    base_fd = fd_count(b.proc.pid)
    warm_rss = rss_kb(b.proc.pid)
    stop = threading.Event()
    errors = []
    ops = [0]
    lock = threading.Lock()

    def churn(tid):
        seq = 0
        s = None
        try:
            s = open_client(b.port, ("soak-%d" % tid).encode(), clean=False, timeout=10.0)
            s.sendall(subscribe_pkt(1, ("soak/%d/#" % tid), 1))
            k, body = read_packet(s)
            assert k == 0x90 and body[:2] == b"\x00\x01" and body[2] == 1, (k, body)
            while not stop.is_set():
                seq += 1
                payload = ("t%d-%d" % (tid, seq)).encode()
                pid = (seq % 60000) + 1
                s.sendall(publish_qos1_pkt("soak/%d/x" % tid, payload, pid))
                # Expect PUBACK for our publish and self-delivered QoS1 PUBLISH; their
                # relative order is not fixed, so handle two packets in any order.
                saw_ack = False
                saw_pub = False
                for _ in range(2):
                    k, body = read_packet(s)
                    if k == 0x40:
                        assert body == pid.to_bytes(2, "big"), (tid, body, pid)
                        saw_ack = True
                    elif (k & 0xF0) == 0x30:
                        m = parse_publish(k, body)
                        assert m["qos"] == 1 and m["topic"] == "soak/%d/x" % tid and m["payload"] == payload, (tid, m)
                        s.sendall(pkt(0x40, m["pkid"].to_bytes(2, "big")))
                        saw_pub = True
                    else:
                        raise AssertionError((tid, k, body))
                assert saw_ack and saw_pub, (tid, saw_ack, saw_pub)
                with lock:
                    ops[0] += 1
                if seq % 25 == 0:
                    # Unsubscribe/resubscribe and reconnect the persistent session.
                    s.sendall(unsubscribe_pkt(2, "soak/%d/#" % tid))
                    k, body = read_packet(s)
                    assert k == 0xB0 and body == b"\x00\x02", (tid, k, body)
                    s.sendall(subscribe_pkt(3, "soak/%d/#" % tid, 1))
                    k, body = read_packet(s)
                    assert k == 0x90 and body == b"\x00\x03\x01", (tid, k, body)
                if seq % 40 == 0:
                    disconnect(s)
                    s = open_client(b.port, ("soak-%d" % tid).encode(), clean=False,
                                    timeout=10.0, expect_present=True)
                    # Reconnect must resume the persistent session.
                    s.sendall(subscribe_pkt(4, "soak/%d/#" % tid, 1))
                    k, body = read_packet(s)
                    assert k == 0x90 and body == b"\x00\x04\x01", (tid, k, body)
        except Exception as e:  # noqa
            errors.append(f"worker {tid}: {type(e).__name__}: {e}")
            stop.set()
        finally:
            if s is not None:
                disconnect(s)

    def retained_updater():
        s = None
        n = 0
        try:
            s = open_client(b.port, b"soak-retained", clean=True, timeout=10.0)
            while not stop.is_set():
                n += 1
                if n % 10 == 0:
                    s.sendall(publish_qos0_pkt("soak/ret", b"", retain=True))
                else:
                    s.sendall(publish_qos0_pkt("soak/ret", ("r%d" % n).encode(), retain=True))
                time.sleep(0.03)
        except Exception as e:  # noqa
            errors.append(f"retained: {type(e).__name__}: {e}")
            stop.set()
        finally:
            if s is not None:
                disconnect(s)

    ts = [threading.Thread(target=churn, args=(i,), daemon=True) for i in range(threads)]
    rt = threading.Thread(target=retained_updater, daemon=True)
    t0 = time.time()
    for t in ts:
        t.start()
    rt.start()
    peak_rss = warm_rss
    peak_fd = base_fd
    samples = []
    while time.time() - t0 < seconds and not stop.is_set():
        time.sleep(1.0)
        if not b.proc.poll() is None:
            raise AssertionError("broker died during soak: " + b.tail())
        rss = rss_kb(b.proc.pid)
        fds = fd_count(b.proc.pid)
        peak_rss = max(peak_rss, rss)
        peak_fd = max(peak_fd, fds)
        samples.append((rss, fds))
        if len(samples) % 5 == 0:
            print(f"soak t={time.time() - t0:.0f}s ops={ops[0]} rss_kb={rss} fd={fds}", flush=True)
    stop.set()
    for t in ts:
        t.join(timeout=15.0)
    rt.join(timeout=10.0)
    elapsed = time.time() - t0
    assert not errors, errors[:5]
    assert ops[0] > 0, "soak made no progress"
    # Post-churn cleanup: wait for persistent sessions to go offline and FDs to settle.
    deadline = time.time() + 8.0
    while time.time() < deadline:
        if fd_count(b.proc.pid) <= base_fd + 2:
            break
        time.sleep(0.2)
    final_fd = fd_count(b.proc.pid)
    assert final_fd <= base_fd + 2, f"FD leak after soak: base={base_fd} peak={peak_fd} final={final_fd}"
    assert peak_rss < warm_rss + 32 * 1024, f"RSS grew too much: warm={warm_rss} peak={peak_rss} KB"
    assert peak_rss < 256 * 1024, f"RSS too high: {peak_rss} KB"
    probe_healthy(b.port)
    print(f"soak: {threads} threads + retained updater for {elapsed:.1f}s, ops={ops[0]} "
          f"({ops[0] / elapsed:.0f} qos1-self-delivery ops/s), fd peak={peak_fd} final={final_fd}, "
          f"rss warm={warm_rss} peak={peak_rss} KB")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--conns", type=int, default=1000)
    ap.add_argument("--fanout", type=int, default=10)
    ap.add_argument("--soak-seconds", type=float, default=30.0)
    ap.add_argument("--threads", type=int, default=40)
    ap.add_argument("--skip-soak", action="store_true")
    args = ap.parse_args()
    if args.skip_soak:
        args.soak_seconds = 0.0
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    try:
        run_scale(args)
    except Exception as e:
        print(f"FAIL: soak/scale: {type(e).__name__}: {e}")
        return 1
    print("ok: scale and soak")
    return 0


if __name__ == "__main__":
    sys.exit(main())
