#!/usr/bin/env python3
"""Persistent durability soak: concurrent QoS1 publishers + one persistent subscriber
while the broker is repeatedly SIGKILLed and restarted on the same data directory.

Contract: every PUBLISH payload for which a publisher observed PUBACK before a crash
must eventually be delivered to the persistent subscriber (at-least-once, duplicates
allowed); persistent sessions/subscriptions survive every crash; the broker restarts
cleanly each time.

Usage:
    python3 tests/soak/persistent_soak.py [--bin ./tio] [--rounds 6] [--interval 2.5]
"""
import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import threading
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.join(ROOT, "tests", "obs"))
from obs_broker import (  # noqa: E402
    connect_pkt, pkt, field, enc_rem, open_mqtt, parse_publish, read_packet_safe,
    ping_ok, disconnect_clean, close_quiet,
)


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


def wait_port(port, timeout=4.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            c.close()
            return True
        except OSError:
            time.sleep(0.04)
    return False


class Broker:
    def __init__(self, bin_path, data_dir, port):
        self.bin_path = bin_path
        self.data_dir = data_dir
        self.port = port
        self.proc = None
        self.log_path = os.path.join(data_dir, "broker.log")

    def start(self):
        env = dict(os.environ)
        env["PORT"] = str(self.port)
        env["TIO_DATA_DIR"] = self.data_dir
        env["TIO_SESSION_EXPIRY_MS"] = "600000"
        env["TIO_RETRY_MS"] = "60000"
        env["TIO_LOG_LEVEL"] = "error"
        logf = open(self.log_path, "ab")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=logf, stderr=subprocess.STDOUT)
        self._logf = logf
        if not wait_port(self.port):
            raise RuntimeError("broker did not start; log tail: " + self.tail())
        time.sleep(0.08)

    def tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-2000:].decode("utf-8", "replace")
        except OSError:
            return ""

    def kill9(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=3)
        try:
            self._logf.close()
        except Exception:
            pass

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        try:
            self._logf.close()
        except Exception:
            pass


def make_qos1_publish(topic, payload, pkid):
    return pkt(0x32, field(topic) + pkid.to_bytes(2, "big") + payload)


def connect_persistent(port, cid, timeout=3.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        except OSError:
            time.sleep(0.05)
            continue
        s.settimeout(2.0)
        s.sendall(connect_pkt(cid, clean=False, keepalive=0))
        st, k, body = read_packet_safe(s, timeout=1.5)
        if st == "pkt" and k == 0x20 and body in (b"\x00\x00", b"\x01\x00"):
            return s, body == b"\x01\x00"
        s.close()
        time.sleep(0.05)
    raise ConnectionError(f"could not connect {cid!r}")


def run_soak(bin_path, rounds, interval):
    data_dir = tempfile.mkdtemp(prefix="tio-psoak-")
    port = free_port()
    broker = Broker(bin_path, data_dir, port)
    acked = set()
    delivered = set()
    delivered_dups = [0]
    errors = []
    lock = threading.Lock()
    stop_pub = threading.Event()
    stop_sub = threading.Event()
    warm = threading.Event()

    def publisher(wid):
        seq = 0
        s = None
        ever = False
        try:
            while not stop_pub.is_set():
                if s is None:
                    s, present = connect_persistent(port, ("pp-%d" % wid).encode())
                    if ever and not present:
                        raise AssertionError(f"publisher {wid}: persistent session missing after crash")
                    ever = True
                seq += 1
                payload = ("p%d-%d" % (wid, seq)).encode()
                pkid = ((seq - 1) % 60000) + 1
                try:
                    s.sendall(make_qos1_publish("psoak/data", payload, pkid))
                    # Wait for PUBACK; crash -> EOF/error, drop this in-flight publish and reconnect.
                    got_ack = False
                    while not got_ack:
                        st, k, body = read_packet_safe(s, timeout=1.2)
                        if st == "pkt" and k == 0x40 and body == pkid.to_bytes(2, "big"):
                            got_ack = True
                        elif st in ("closed", "timeout"):
                            raise ConnectionError("puback lost")
                        # Ignore anything unexpected (should not happen)
                    with lock:
                        acked.add(payload)
                    warm.set()
                except (OSError, ConnectionError):
                    close_quiet(s)
                    s = None
                    time.sleep(0.05)
        except Exception as e:  # noqa
            errors.append(f"publisher {wid}: {type(e).__name__}: {e}")
        finally:
            if s is not None:
                close_quiet(s)

    def subscriber():
        s = None
        ever = False
        try:
            while not stop_sub.is_set():
                if s is None:
                    s, present = connect_persistent(port, b"ps-soak")
                    if ever and not present:
                        raise AssertionError("subscriber persistent session missing after crash")
                    ever = True
                try:
                    st, k, body = read_packet_safe(s, timeout=0.3)
                except Exception:
                    close_quiet(s)
                    s = None
                    continue
                if st == "timeout":
                    continue
                if st != "pkt":
                    close_quiet(s)
                    s = None
                    continue
                if (k & 0xF0) == 0x30:
                    m = parse_publish(k, body)
                    if m["qos"] == 1:
                        try:
                            s.sendall(pkt(0x40, m["pkid"].to_bytes(2, "big")))
                        except OSError:
                            close_quiet(s)
                            s = None
                            continue
                    with lock:
                        if m["payload"] in delivered:
                            delivered_dups[0] += 1
                        delivered.add(m["payload"])
        except Exception as e:  # noqa
            errors.append(f"subscriber: {type(e).__name__}: {e}")
        finally:
            if s is not None:
                close_quiet(s)

    # Initial subscriber subscription (persistent clean=0) before publishers start.
    try:
        broker.start()
        sub, _ = connect_persistent(port, b"ps-soak")
        sub.sendall(pkt(0x82, b"\x00\x01" + field(b"psoak/#") + b"\x01"))
        st, k, body = read_packet_safe(sub, timeout=2.0)
        assert st == "pkt" and k == 0x90 and body == b"\x00\x01\x01", (st, k, body)
        disconnect_clean(sub)

        pubs = [threading.Thread(target=publisher, args=(i,), daemon=True) for i in range(3)]
        sthr = threading.Thread(target=subscriber, daemon=True)
        sthr.start()
        for t in pubs:
            t.start()
        warm.wait(timeout=4.0)
        start = time.time()
        for rnd in range(rounds):
            time.sleep(interval)
            broker.kill9()
            time.sleep(0.35)
            broker.start()
        time.sleep(2.0)
        stop_pub.set()
        for t in pubs:
            t.join(timeout=5.0)
        # Drain: wait until every PUBACKed payload has been observed by the subscriber.
        deadline = time.time() + 12.0
        with lock:
            missing = set(acked) - set(delivered)
        while missing and time.time() < deadline:
            time.sleep(0.1)
            with lock:
                missing = set(acked) - set(delivered)
        with lock:
            acked_n = len(acked)
            delivered_n = len(delivered)
            missing_n = len(missing)
            dups = delivered_dups[0]
        if errors:
            raise AssertionError(f"worker errors: {errors[:4]}; missing={missing_n}")
        assert missing_n == 0, f"{missing_n} acked messages never delivered; sample={list(missing)[:5]}"
        assert acked_n >= 20, f"too little traffic: acked={acked_n}"
        stop_sub.set()
        sthr.join(timeout=6.0)
        # Broker healthy after the final restart.
        probe, _ = open_mqtt(port, "psoak-probe", clean=True)
        ping_ok(probe)
        disconnect_clean(probe)
        elapsed = time.time() - start
        print(f"ok: persistent soak rounds={rounds} acked={acked_n} delivered_unique={delivered_n} "
              f"duplicates={dups} elapsed={elapsed:.1f}s")
    finally:
        broker.stop()
        if os.environ.get("PSOAK_KEEP"):
            print("kept data dir:", data_dir)
        else:
            shutil.rmtree(data_dir, ignore_errors=True)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--rounds", type=int, default=6)
    ap.add_argument("--interval", type=float, default=2.5)
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    try:
        run_soak(args.bin, args.rounds, args.interval)
    except Exception as e:
        print(f"FAIL: soak/persistent: {type(e).__name__}: {e}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
