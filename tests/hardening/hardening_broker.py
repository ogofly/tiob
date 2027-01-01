#!/usr/bin/env python3
"""Gatekeeper hardening acceptance tests: early protocol rejection, half-open handshake
timeout, metrics HTTP idle timeout, and PBKDF2 auth-flood non-starvation.

Usage:
    python3 tests/hardening/hardening_broker.py [--bin ./tio]

Contract under test:
  1. Early fixed-header validation (aligned with Mosquitto 2.1.2):
     - before CONNECT, any first byte whose packet type is not CONNECT (0x10) closes the
       connection immediately, without waiting for remaining length/body;
     - after CONNECT, first byte type 0 (reserved) closes immediately;
     - once the remaining-length varint is complete: PUBACK/PUBREC/PUBREL/PUBCOMP/UNSUBACK
       (types 4,5,6,7,11) with remaining length != 2 close immediately, and
       PINGREQ/PINGRESP/DISCONNECT (types 12,13,14) with remaining length != 0 close
       immediately, without waiting for body bytes;
     - correct length with an incomplete body still waits for the body; will messages fire
       on early protocol-error closes.
  2. TIO_CONNECT_TIMEOUT_MS (config key connect_timeout_ms; positive, default 10000):
     half-open/pre-CONNECT connections are closed after the timeout, freeing session slots
     and FDs; established connections with keepalive=0 are unaffected.
  3. TIO_METRICS_TIMEOUT_MS (config key metrics_timeout_ms; positive, default 5000):
     slow/partial HTTP connections on the metrics listener are closed after the timeout and
     release their FDs; MQTT and other scrapes stay responsive. Invalid values fail startup.
  4. Auth hash cost isolation: with 20 concurrent wrong-password CONNECTs using a 600,000
     iteration PBKDF2 user, a healthy MQTT connection's PING latency stays bounded
     (< 500ms) while the broker remains functional; all bad logins are refused eventually
     (no starvation of event loop I/O by a single auth hash burst).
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
    Broker, connect_pkt, field, pkt, enc_rem, read_packet_safe, open_mqtt,
    expect_connack_refused, subscribe, disconnect_clean, close_quiet, ping_ok,
    hash_password, scrape, http_get_raw,
)


def fd_count(pid):
    proc_fd = "/proc/%d/fd" % pid
    if os.path.isdir(proc_fd):
        return len(os.listdir(proc_fd))
    out = subprocess.run(["lsof", "-p", str(pid)], capture_output=True, text=True)
    if out.returncode != 0:
        raise RuntimeError("cannot count FDs: " + out.stderr)
    return len([l for l in out.stdout.splitlines() if l.strip()]) - 1


def send_probe(port, fresh, data, idle=0.25, total=0.7):
    """Open a socket (optionally CONNECT it), send bytes, return (response_bytes, closed, elapsed)."""
    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    s.settimeout(2.0)
    try:
        if not fresh:
            s.sendall(connect_pkt("hp-conn"))
            st, k, b = read_packet_safe(s, timeout=1.0)
            assert (st, k, b) == ("pkt", 0x20, b"\x00\x00"), (st, k, b)
        s.sendall(data)
        t0 = time.time()
        out = b""
        closed = False
        end = time.time() + total
        while time.time() < end:
            s.settimeout(idle)
            try:
                chunk = s.recv(4096)
            except socket.timeout:
                break
            except (ConnectionResetError, BrokenPipeError, OSError):
                closed = True
                break
            if not chunk:
                closed = True
                break
            out += chunk
        return out, closed, time.time() - t0
    finally:
        try:
            s.close()
        except OSError:
            pass


def test_early_protocol_rejection_matches_mosquitto(bin_path):
    b = Broker(bin_path, {"TIO_LOG_LEVEL": "error"}).start()
    try:
        # Fresh connection: any packet type other than CONNECT closes immediately on first byte
        for ptype in [0, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15]:
            data, closed, _ = send_probe(b.port, True, bytes([ptype << 4]))
            assert closed, f"fresh first byte type {ptype} should close immediately"
        data, closed, _ = send_probe(b.port, True, bytes([0x10]), idle=0.2, total=0.5)
        assert not closed and data == b"", ("fresh CONNECT header must wait for body", data, closed)

        # Connected: reserved type 0 closes on first byte; type 15 waits for header/body
        data, closed, _ = send_probe(b.port, False, bytes([0x00]))
        assert closed, "connected reserved type 0 must close immediately"
        data, closed, _ = send_probe(b.port, False, bytes([0x00, 0x05]))
        assert closed, "connected type 0 with RL must close immediately"
        data, closed, _ = send_probe(b.port, False, bytes([0xF0]), idle=0.2, total=0.45)
        assert not closed, "type 15 header alone should wait for remaining length"
        data, closed, _ = send_probe(b.port, False, bytes([0xF0, 0x00]))
        assert closed, "reserved type 15 complete frame must close"

        # Fixed remaining length types: wrong RL closes right after the varint (no body sent)
        fixed = [(0x40, 2), (0x50, 2), (0x62, 2), (0x70, 2), (0xB0, 2),
                 (0xC0, 0), (0xD0, 0), (0xE0, 0)]
        for hdr, need in fixed:
            for rl in [0, 1, 2, 3, 10, 127]:
                if rl == need:
                    continue
                data, closed, elapsed = send_probe(b.port, False, bytes([hdr, rl]))
                assert closed, f"hdr {hdr:#x} RL={rl} (need {need}) must close early"
        # Correct length but incomplete body still waits, then accepts the completion
        for pkt_bytes, follow, kind in [
            (bytes([0x40, 0x02]), bytes([0x00, 0x01]), "puback"),   # PUBACK: unknown ignored
            (bytes([0x62, 0x02]), bytes([0x00, 0x01]), "pubrel"),   # PUBREL: PUBCOMP + ping
            (bytes([0xB0, 0x02]), bytes([0x00, 0x01]), "unsuback"), # UNSUBACK server-only -> close
        ]:
            s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
            s.settimeout(2.0)
            try:
                s.sendall(connect_pkt("hp-wait"))
                assert read_packet_safe(s, 1.0)[:2] == ("pkt", 0x20)
                s.sendall(pkt_bytes)
                st, k, body = read_packet_safe(s, timeout=0.25)
                assert st == "timeout", ("incomplete body must wait", pkt_bytes.hex(), st, k, body)
                s.sendall(follow)
                if kind == "unsuback":
                    st, k, body = read_packet_safe(s, timeout=0.8)
                    assert st == "closed", ("server-only packet should close", st, k, body)
                else:
                    s.sendall(b"\xc0\x00")
                    want = 1 if kind == "puback" else 2
                    got = []
                    for _ in range(want):
                        st, k, body = read_packet_safe(s, timeout=1.0)
                        assert st == "pkt", (kind, st, k, body)
                        got.append((k, body))
                    assert (0xD0, b"") in got, (kind, got)
                    if kind == "pubrel":
                        assert (0x70, b"\x00\x01") in got, got
                    else:
                        assert len(got) == 1, got  # unknown PUBACK produces no response
            finally:
                s.close()

        # Trailing invalid header after a valid frame closes promptly (fuzz regression)
        s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
        s.settimeout(2.0)
        try:
            s.sendall(connect_pkt("hp-trail"))
            assert read_packet_safe(s, 1.0)[0] == "pkt"
            # valid PUBREC(unknown) -> PUBREL 62 02 00 63, then invalid type-0 byte 0x07
            s.sendall(bytes([0x50, 0x02, 0x00, 0x63, 0x07]))
            got = b""
            t0 = time.time()
            closed = False
            while time.time() - t0 < 0.8:
                st, k, body = read_packet_safe(s, timeout=0.25)
                if st == "pkt":
                    got += bytes([k]) + enc_rem(len(body)) + body
                elif st == "closed":
                    closed = True
                    break
            assert got == bytes([0x62, 0x02, 0x00, 0x63]), got.hex()
            assert closed, "trailing invalid fixed header must close promptly"
        finally:
            s.close()

        # Will still fires when a connection is closed by early header rejection
        watcher, _ = open_mqtt(b.port, "hp-watch")
        assert subscribe(watcher, 1, "w/#", 0) == [0]
        v = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
        v.settimeout(2.0)
        flags = 0x02 | 0x04
        body = (field(b"MQTT") + bytes([4, flags]) + (60).to_bytes(2, "big") + field(b"hp-will")
                + field(b"w/x") + field(b"bye"))
        v.sendall(pkt(0x10, body))
        assert read_packet_safe(v, 1.0)[:2] == ("pkt", 0x20)
        v.sendall(bytes([0x40, 0x01]))  # early malformed PUBACK RL
        st, k, body = read_packet_safe(watcher, timeout=1.0)
        assert st == "pkt" and (k & 0xF0) == 0x30, (st, k, body)
        tl = int.from_bytes(body[:2], "big")
        assert body[2:2 + tl] == b"w/x" and body[2 + tl:] == b"bye", body
        close_quiet(v)
        disconnect_clean(watcher)
    finally:
        b.stop()


def test_connect_handshake_timeout_frees_half_open_slots(bin_path):
    b = Broker(bin_path, {"TIO_MAX_SESSIONS": 4, "TIO_CONNECT_TIMEOUT_MS": 350,
                          "TIO_LOG_LEVEL": "error"}).start()
    try:
        # An established client is not affected by the connect timeout.
        established, _ = open_mqtt(b.port, "hc-ok", clean=True, keepalive=0)
        half = []
        # Three half-open connections: two silent, one stalled mid-CONNECT header
        for i in range(3):
            s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
            s.settimeout(2.0)
            if i == 2:
                s.sendall(connect_pkt("hc-partial")[:4])
            half.append(s)
        time.sleep(0.12)
        # All four session slots are now held (1 established + 3 pre-CONNECT half-open).
        # Verify that a new CONNECT cannot get in while half-open slots are held.
        s4 = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
        s4.sendall(connect_pkt("hc-fourth"))
        st, k, body = read_packet_safe(s4, timeout=0.8)
        assert st == "closed", f"expected no slot while half-open held, got {st} {k} {body}"
        s4.close()

        # After connect_timeout_ms all half-open sockets are closed and slots freed.
        deadline = time.time() + 1.5
        for s in half:
            closed = False
            while time.time() < deadline:
                try:
                    s.settimeout(0.2)
                    if s.recv(1) == b"":
                        closed = True
                        break
                except socket.timeout:
                    continue
                except (ConnectionResetError, OSError):
                    closed = True
                    break
            assert closed, "half-open connection was not closed by connect timeout"
            s.close()
        probe, _ = open_mqtt(b.port, "hc-probe", clean=True)
        ping_ok(probe)
        ping_ok(established)
        disconnect_clean(probe)
        time.sleep(0.6)
        ping_ok(established)  # keepalive=0 established survived the timeout window
        disconnect_clean(established)

        # Invalid env values fail startup loudly
        for val in ["abc", "0"]:
            br = Broker(bin_path, {"TIO_CONNECT_TIMEOUT_MS": val})
            code, tail = br.start(expect_fail=True)
            assert code != 0 and tail.strip(), (val, code, tail)
    finally:
        b.stop()


def test_metrics_http_idle_timeout_frees_slow_connections(bin_path):
    mport = Broker._free_port()
    b = Broker(bin_path, {"TIO_METRICS_LISTEN": f"127.0.0.1:{mport}",
                          "TIO_METRICS_TIMEOUT_MS": 350, "TIO_LOG_LEVEL": "error"}).start()
    try:
        base_fd = fd_count(b.proc.pid)
        slow = []
        for i in range(3):
            s = socket.create_connection(("127.0.0.1", mport), timeout=2.0)
            if i != 0:
                s.sendall(b"GET /met")
            slow.append(s)
        time.sleep(0.12)
        assert fd_count(b.proc.pid) >= base_fd + 3, "slow HTTP connections were not accepted"
        # MQTT stays responsive while HTTP clients stall
        probe, _ = open_mqtt(b.port, "hm-probe", clean=True)
        ping_ok(probe)
        # After metrics timeout, slow sockets are closed and FDs released
        deadline = time.time() + 1.5
        for s in slow:
            closed = False
            while time.time() < deadline:
                try:
                    s.settimeout(0.2)
                    if s.recv(1) == b"":
                        closed = True
                        break
                except socket.timeout:
                    continue
                except (ConnectionResetError, OSError):
                    closed = True
                    break
            assert closed, "slow metrics HTTP connection was not closed by timeout"
            s.close()
        deadline = time.time() + 1.0
        while time.time() < deadline and fd_count(b.proc.pid) > base_fd + 1:
            time.sleep(0.05)
        assert fd_count(b.proc.pid) <= base_fd + 1, (base_fd, fd_count(b.proc.pid))
        # Normal scrape still works after timeout cleanup
        m = scrape(mport)
        assert m["tio_connections_connected"] >= 1
        ping_ok(probe)
        disconnect_clean(probe)

        # invalid timeout values fail startup
        for val in ["abc", "0"]:
            br = Broker(bin_path, {"TIO_METRICS_LISTEN": f"127.0.0.1:{Broker._free_port()}",
                                   "TIO_METRICS_TIMEOUT_MS": val})
            code, tail = br.start(expect_fail=True)
            assert code != 0 and tail.strip(), (val, code, tail)
    finally:
        b.stop()


def test_auth_hash_cost_does_not_starve_mqtt(bin_path):
    d = tempfile.mkdtemp(prefix="tio-hard-auth-")
    try:
        users_path = os.path.join(d, "users")
        with open(users_path, "w") as f:
            f.write("alice:" + hash_password("secret", iterations=600000) + "\n")
        b = Broker(bin_path, {"TIO_USERS_FILE": users_path, "TIO_LOG_LEVEL": "error"}).start()
        try:
            healthy, _ = open_mqtt(b.port, "ha-healthy", username="alice", password="secret",
                                   timeout=5.0)
            ping_ok(healthy, timeout=2.0)

            results = []
            lock = threading.Lock()
            started = threading.Event()

            def bad_auth(i):
                try:
                    s = socket.create_connection(("127.0.0.1", b.port), timeout=5.0)
                    s.settimeout(8.0)
                    s.sendall(connect_pkt("ha-bad-%d" % i, username="alice", password="wrong"))
                    started.set()
                    st, k, body = read_packet_safe(s, timeout=6.0)
                    with lock:
                        results.append((i, st, k, body))
                    s.close()
                except Exception as e:  # noqa
                    with lock:
                        results.append((i, "ERR", None, repr(e)))

            threads = [threading.Thread(target=bad_auth, args=(i,)) for i in range(20)]
            for t in threads:
                t.start()
            time.sleep(0.02)
            # Probe PING latency repeatedly while the 20 expensive hashes are processed.
            max_lat = 0.0
            pings = 0
            probe_end = time.time() + 4.0
            while time.time() < probe_end:
                t0 = time.time()
                ping_ok(healthy, timeout=1.5)
                dt = time.time() - t0
                max_lat = max(max_lat, dt)
                pings += 1
                if all(not t.is_alive() for t in threads):
                    break
                time.sleep(0.015)
            for t in threads:
                t.join(timeout=8.0)
            assert len(results) == 20, results
            for i, st, k, body in results:
                assert st == "pkt" and k == 0x20 and body and len(body) == 2 and body[1] in (4, 5), \
                    (i, st, k, body)
            assert pings >= 2
            assert max_lat < 0.5, f"auth hash burst starved MQTT: max ping latency {max_lat:.3f}s"
            ping_ok(healthy, timeout=1.0)
            disconnect_clean(healthy)
        finally:
            b.stop()
    finally:
        shutil.rmtree(d, ignore_errors=True)


TESTS = [
    ("early protocol rejection matches Mosquitto", test_early_protocol_rejection_matches_mosquitto),
    ("connect handshake timeout frees half-open slots", test_connect_handshake_timeout_frees_half_open_slots),
    ("metrics HTTP idle timeout frees slow connections", test_metrics_http_idle_timeout_frees_slow_connections),
    ("auth hash burst does not starve MQTT", test_auth_hash_cost_does_not_starve_mqtt),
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
            print(f"ok: hardening/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: hardening/{name}: {type(e).__name__}: {e}")
    print(f"hardening: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
