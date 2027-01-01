#!/usr/bin/env python3
"""Mutation fuzzer for ./tio (MQTT 3.1.1 broker).

Starts the broker on a free port, hammers it with new connections carrying seeded
valid MQTT packets plus bit-flip/truncation/oversized-remaining-length/random
mutations, and periodically runs a normal pub/sub health check. The broker must
stay alive, serve the health check, and keep its RSS bounded.

Usage:
    python3 tests/fuzz/fuzz_broker.py --bin ./tio --seconds 60 --seed 1
"""
import argparse
import os
import random
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time

DEFAULT_RATE = 300          # new connections per second (keeps ephemeral ports safe)
DEFAULT_RSS_MB = 128        # absolute RSS ceiling during the run
HEALTH_INTERVAL = 0.25
MAX_PAYLOAD = 2048

_current_proc = None
_current_log = None


class FuzzFailure(Exception):
    pass


def free_port():
    s = socket.socket()
    try:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]
    finally:
        s.close()


# ---- packet builders -------------------------------------------------------

def enc_rem(n):
    out = b""
    while True:
        b = n % 128
        n //= 128
        if n:
            out += bytes([b | 128])
        else:
            return out + bytes([b])


def pkt(kind, body):
    return bytes([kind]) + enc_rem(len(body)) + body


def field(b):
    return len(b).to_bytes(2, "big") + b


def connect_pkt(cid, flags=0x02, keepalive=60, extra=b""):
    body = field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + field(cid) + extra
    return pkt(0x10, body)


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def unsubscribe_pkt(pkid, filt):
    return pkt(0xA2, pkid.to_bytes(2, "big") + field(filt))


def publish_pkt(topic, payload=b"x", retain=False, qos=0, dup=False, pkid=None):
    flags = (8 if dup else 0) | (qos << 1) | (1 if retain else 0)
    body = field(topic)
    if qos > 0:
        body += (pkid or 1).to_bytes(2, "big")
    return pkt(0x30 | flags, body + payload)


PINGREQ = b"\xc0\x00"
DISCONNECT = b"\xe0\x00"

WILL_EXTRA = field(b"fz/will") + field(b"bye")

# Seed corpus: valid MQTT 3.1.1 packets, some carrying will/retain/QoS1.
CORPUS = [
    connect_pkt(b"fz-c1"),
    connect_pkt(b"fz-c2", flags=0x06, extra=WILL_EXTRA),
    connect_pkt(b"fz-c3", keepalive=1),
    connect_pkt(b"fz-c4", flags=0x26, extra=WILL_EXTRA),
    connect_pkt(b""),
    subscribe_pkt(1, b"fz/a", 0),
    subscribe_pkt(2, b"fz/#", 1),
    subscribe_pkt(3, b"+/b", 2),
    unsubscribe_pkt(4, b"fz/a"),
    publish_pkt(b"fz/a", b"hello"),
    publish_pkt(b"fz/retain", b"saved", retain=True),
    publish_pkt(b"fz/retain", b"", retain=True),
    publish_pkt(b"fz/q1", b"qos1", qos=1, pkid=7),
    publish_pkt(b"$SYS/probe", b"s"),
    PINGREQ,
    DISCONNECT,
]


def random_bytes(rng, n):
    return bytes(rng.randrange(256) for _ in range(n))


def mutate(rng, data):
    """Return a mutated copy of `data`; sometimes returns entirely random bytes."""
    choice = rng.randrange(10)
    if choice == 0:  # bit flips
        d = bytearray(data or b"\x00")
        for _ in range(1 + rng.randrange(4)):
            i = rng.randrange(len(d))
            d[i] ^= 1 << rng.randrange(8)
        return bytes(d)
    if choice == 1:  # truncate
        if not data:
            return b""
        return data[:rng.randrange(len(data) + 1)]
    if choice == 2:  # append random tail
        return data + random_bytes(rng, 1 + rng.randrange(32))
    if choice == 3:  # oversized/impossible remaining length header
        if len(data) >= 2:
            return bytes([data[0]]) + b"\xff\xff\xff\xff\x01" + data[2:]
        return b"\x30\x81\x80\x40"
    if choice == 4:  # splice out a middle chunk
        if len(data) > 2:
            a = rng.randrange(len(data))
            b = rng.randint(a, len(data))
            return data[:a] + data[b:]
        return random_bytes(rng, rng.randint(1, 32))
    if choice == 5:  # duplicate a prefix
        if not data:
            return random_bytes(rng, rng.randint(1, 16))
        return data + data[:rng.randrange(len(data) + 1)]
    if choice == 6:  # zero/shorten a length field
        d = bytearray(data or b"\x00\x00")
        for _ in range(1 + rng.randrange(3)):
            if len(d):
                d[rng.randrange(len(d))] = rng.choice([0, 1, 0x7F, 0x80, 0xFF])
        return bytes(d)
    if choice == 7:  # oversized remaining length (> 1 MiB)
        if len(data) >= 2:
            return bytes([data[0]]) + b"\x81\x80\x40" + data[2:]
        return b"\x30\x81\x80\x40"
    # pure random bytes
    return random_bytes(rng, rng.randint(1, 128))


def make_payload(rng, iteration):
    mode = rng.randrange(10)
    if mode < 5:
        # A valid CONNECT plus one mutated packet, sometimes a second one.
        out = connect_pkt(("fz-%d" % (iteration % 1000)).encode())
        out += mutate(rng, rng.choice(CORPUS))
        if rng.randrange(2) == 0:
            out += mutate(rng, rng.choice(CORPUS))
        return out
    if mode == 5:
        return connect_pkt(b"fz-big") + b"\x30\x81\x80\x40"
    if mode == 6:
        return random_bytes(rng, rng.randint(1, 128))
    if mode == 7:
        out = connect_pkt(("fz-v-%d" % (iteration % 1000)).encode())
        out += subscribe_pkt(1, b"fz/#", 0)
        out += publish_pkt(b"fz/a", ("v%d" % iteration).encode())
        out += PINGREQ + DISCONNECT
        return out
    if mode == 8:
        return mutate(rng, rng.choice(CORPUS))
    out = connect_pkt(("fz-m-%d" % (iteration % 1000)).encode(), flags=0x06, extra=WILL_EXTRA)
    out += mutate(rng, rng.choice(CORPUS))
    return out


# ---- network helpers -------------------------------------------------------

def recv_packet(s, timeout=2.0):
    s.settimeout(timeout)
    first = s.recv(1)
    if not first:
        raise FuzzFailure("connection closed while waiting for reply")
    rem = 0
    mult = 1
    for _ in range(4):
        b = s.recv(1)
        if not b:
            raise FuzzFailure("connection closed in remaining length")
        x = b[0]
        rem += (x & 127) * mult
        if not (x & 128):
            break
        mult *= 128
    else:
        raise FuzzFailure("remaining length too long in reply")
    body = b""
    while len(body) < rem:
        chunk = s.recv(rem - len(body))
        if not chunk:
            raise FuzzFailure("connection closed in packet body")
        body += chunk
    return first[0], body


def wait_connack(s):
    kind, body = recv_packet(s)
    if kind != 0x20 or len(body) != 2 or body != b"\x00\x00":
        raise FuzzFailure(f"bad CONNACK kind={kind:#x} body={body!r}")


def health_check(port, topic, seq):
    sub = None
    pub = None
    try:
        sub = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        sub.sendall(connect_pkt(("hz-sub-%d" % (seq % 100000)).encode()))
        wait_connack(sub)
        sub.sendall(subscribe_pkt(1, topic, 0))
        kind, body = recv_packet(sub)
        if kind != 0x90 or len(body) != 3 or body[0:2] != b"\x00\x01" or body[2] != 0:
            raise FuzzFailure(f"bad SUBACK kind={kind:#x} body={body!r}")

        pub = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        pub.sendall(connect_pkt(("hz-pub-%d" % (seq % 100000)).encode()))
        wait_connack(pub)
        payload = ("health-%d" % seq).encode()
        pub.sendall(publish_pkt(topic, payload))
        pub.sendall(DISCONNECT)

        deadline = time.monotonic() + 2.0
        while True:
            if time.monotonic() > deadline:
                raise FuzzFailure("health check publish was not delivered")
            kind, body = recv_packet(sub, timeout=max(0.05, deadline - time.monotonic()))
            if kind >> 4 == 3:  # PUBLISH
                if len(body) < 2:
                    raise FuzzFailure(f"short health PUBLISH body={body!r}")
                tlen = int.from_bytes(body[0:2], "big")
                if body[2:2 + tlen] != topic or body[2 + tlen:] != payload:
                    raise FuzzFailure(f"health PUBLISH mismatch body={body!r}")
                break
    finally:
        for s in (sub, pub):
            if s is not None:
                try:
                    s.close()
                except OSError:
                    pass


def fuzz_attempt(port, payload, rng):
    s = socket.socket()
    s.settimeout(1.0)
    try:
        s.connect(("127.0.0.1", port))
        if len(payload) > 8 and rng.randrange(4) == 0:
            cut = rng.randrange(len(payload) + 1)
            s.sendall(payload[:cut])
            s.sendall(payload[cut:])
        else:
            s.sendall(payload)
        # Close write side so the broker sees EOF after processing the bytes.
        try:
            s.shutdown(socket.SHUT_WR)
        except OSError:
            pass
    except (BrokenPipeError, ConnectionResetError):
        pass
    finally:
        s.close()


def read_rss_kb(pid):
    try:
        out = subprocess.run(
            ["ps", "-o", "rss=", "-p", str(pid)],
            capture_output=True, text=True, timeout=2.0, check=False,
        )
    except Exception:
        return None
    text = out.stdout.strip()
    if out.returncode != 0 or not text:
        return None
    try:
        return int(text.split()[0])
    except ValueError:
        return None


def start_broker(bin_path):
    global _current_proc, _current_log
    for _ in range(5):
        port = free_port()
        log = tempfile.NamedTemporaryFile(prefix="fuzz-tio-", suffix=".log", delete=False)
        env = dict(os.environ)
        env["PORT"] = str(port)
        proc = subprocess.Popen([os.path.abspath(bin_path)], env=env,
                                stdout=log, stderr=subprocess.STDOUT)
        _current_proc = proc
        _current_log = log.name
        end = time.monotonic() + 5.0
        while time.monotonic() < end:
            if proc.poll() is not None:
                break
            try:
                c = socket.create_connection(("127.0.0.1", port), timeout=0.2)
                c.close()
                log.close()
                return proc, port, log.name
            except OSError:
                time.sleep(0.05)
        # Failed attempt: clean up before retrying another port.
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=1)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        log.close()
        try:
            os.unlink(log.name)
        except OSError:
            pass
        _current_proc = None
        _current_log = None
    raise RuntimeError(f"could not start/connect to {bin_path}")


def stop_broker(proc, log_path, keep_log=False):
    global _current_proc, _current_log
    if proc is not None and proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=2.0)
        except subprocess.TimeoutExpired:
            proc.kill()
            try:
                proc.wait(timeout=2.0)
            except subprocess.TimeoutExpired:
                pass
    if log_path and not keep_log:
        try:
            os.unlink(log_path)
        except OSError:
            pass
    if proc is _current_proc:
        _current_proc = None
        _current_log = None


def tail_file(path, limit=2000):
    try:
        with open(path, "rb") as f:
            data = f.read()
        return data[-limit:].decode("utf-8", "replace")
    except OSError:
        return ""


def on_signal(signum, _frame):
    proc = _current_proc
    log = _current_log
    if proc is not None:
        stop_broker(proc, log, keep_log=False)
    raise SystemExit(128 + signum)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--seconds", type=int, default=60)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--rate", type=int, default=DEFAULT_RATE)
    ap.add_argument("--rss-mb", type=int, default=DEFAULT_RSS_MB)
    args = ap.parse_args()

    if args.seconds <= 0:
        ap.error("--seconds must be positive")
    if args.rate <= 0:
        ap.error("--rate must be positive")
    if not os.path.exists(args.bin):
        print(f"fuzz: missing broker binary: {args.bin} (run blood build)", file=sys.stderr)
        return 2

    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, on_signal)

    rng = random.Random(args.seed)
    proc = None
    log_path = None
    iterations = 0
    health_count = 0
    max_rss = 0
    current_info = "line 0: (no input yet)"
    started = time.monotonic()
    try:
        proc, port, log_path = start_broker(args.bin)
        baseline = read_rss_kb(proc.pid)
        if baseline is None:
            raise FuzzFailure("could not read broker RSS")
        max_rss = baseline
        rss_limit = max(args.rss_mb * 1024, baseline * 4)
        health_topic = (f"__tio_fuzz_health/{args.seed}/{os.getpid()}").encode()
        last_health = 0.0
        next_slot = started
        deadline = started + args.seconds
        slot = 1.0 / args.rate

        while True:
            now = time.monotonic()
            if now >= deadline:
                break
            if now - last_health >= HEALTH_INTERVAL:
                health_check(port, health_topic, iterations)
                health_count += 1
                last_health = time.monotonic()
                rss = read_rss_kb(proc.pid)
                if rss is None:
                    raise FuzzFailure("broker process disappeared while reading RSS")
                if rss > max_rss:
                    max_rss = rss
                if rss > rss_limit:
                    raise FuzzFailure(f"RSS {rss} KB exceeded limit {rss_limit} KB")
            if proc.poll() is not None:
                raise FuzzFailure(f"broker exited with status {proc.returncode}")

            payload = make_payload(rng, iterations)
            current_info = (f"iteration {iterations}, payload_length {len(payload)}, "
                            f"payload_hex {payload[:256].hex()}"
                            + ("..." if len(payload) > 256 else ""))
            try:
                fuzz_attempt(port, payload, rng)
            except OSError as exc:
                if proc.poll() is not None:
                    raise FuzzFailure(f"broker exited during attempt: {exc!r}")
                raise FuzzFailure(f"connection/send failed: {exc!r}")
            iterations += 1

            next_slot += slot
            delay = next_slot - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            else:
                next_slot = time.monotonic()

        # Final liveness and serviceability after the last fuzz connection.
        if proc.poll() is not None:
            raise FuzzFailure(f"broker exited with status {proc.returncode}")
        health_check(port, health_topic, iterations)
        health_count += 1
        rss = read_rss_kb(proc.pid)
        if rss is not None and rss > max_rss:
            max_rss = rss
        print(f"ok: fuzz seed={args.seed} iterations={iterations} "
              f"health_checks={health_count} max_rss_kb={max_rss} "
              f"seconds={time.monotonic() - started:.1f}")
        stop_broker(proc, log_path, keep_log=False)
        return 0
    except Exception as exc:
        print(f"FUZZ FAIL seed={args.seed} {current_info}", file=sys.stderr)
        print(f"reason: {exc}", file=sys.stderr)
        print(f"rerun: python3 {os.path.abspath(__file__)} --bin {args.bin} "
              f"--seconds {args.seconds} --seed {args.seed}", file=sys.stderr)
        if log_path:
            tail = tail_file(log_path)
            if tail:
                print("broker log tail:", file=sys.stderr)
                print(tail, file=sys.stderr)
        if proc is not None:
            stop_broker(proc, log_path, keep_log=False)
        elif log_path:
            try:
                os.unlink(log_path)
            except OSError:
                pass
        return 1


if __name__ == "__main__":
    sys.exit(main())
