#!/usr/bin/env python3
"""Gatekeeper acceptance test for P3: persistence and crash recovery.

Black-box over raw MQTT 3.1.1 sockets. Starts ./tio with TIO_DATA_DIR pointing at a
temporary directory, stops it with SIGTERM or SIGKILL, and restarts it on the same
data directory.

Usage:
    python3 tests/persistence/persistence_broker.py [--bin ./tio]

Contract under test:
  - TIO_DATA_DIR enables on-disk persistence (unset/empty keeps memory-only mode).
    Data directory contains `journal` and may contain `snapshot` (compaction).
  - Durable state: retained messages, clean=0 persistent sessions (existence, offline time,
    subscriptions, granted QoS, outbound QoS1/2 inflight and waiting queues, inbound QoS2
    pending). Session expiry counts from persisted offline time across restarts.
  - Durability rule: no acknowledgement (PUBACK/PUBREC/PUBCOMP) leaves before the state it
    commits is durably on disk. SIGKILL immediately after receiving an ACK must not lose it.
  - Recovery: start replays snapshot + journal; a torn/garbage tail in the journal is ignored
    (all earlier committed records still recovered); a corrupt `snapshot` makes startup fail
    loudly (non-zero exit, no silent empty start).
"""
import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time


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


DISCONNECT = b"\xe0\x00"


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


def connect_session(port, cid, clean=True, timeout=2.0):
    end = time.time() + timeout
    last = None
    while True:
        s = socket.create_connection(("127.0.0.1", port), timeout=3.0)
        s.sendall(connect_pkt(cid, clean=clean))
        st, kind, body = recv_packet(s, timeout=1.0)
        if st == "pkt" and kind == 0x20 and body is not None and len(body) == 2 and body[1] == 0:
            return s, bool(body[0] & 1)
        last = (st, kind, body)
        s.close()
        if time.time() >= end:
            raise AssertionError((cid, last))
        time.sleep(0.05)


def subscribe_code(s, pkid, filt, qos):
    s.sendall(subscribe_pkt(pkid, filt, qos))
    st, kind, body = recv_packet(s)
    assert (st, kind) == ("pkt", 0x90), (filt, qos, st, kind, body)
    assert body[:2] == pkid.to_bytes(2, "big"), (filt, body)
    return body[2]


def parse_publish(kind, body):
    assert kind is not None and (kind & 0xF0) == 0x30, (kind, body)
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
    return parse_publish(kind, body)


def expect_no_publish(s, timeout=0.35):
    st, kind, body = recv_packet(s, timeout=timeout)
    assert st == "timeout", f"unexpected frame/state: {st} {kind} {body}"


def expect_kind(s, kind, body=None, timeout=2.0):
    st, k, b = recv_packet(s, timeout=timeout)
    assert st == "pkt" and k == kind, (hex(kind), st, k, b)
    if body is not None:
        assert b == body, (hex(kind), b, body)
    return b


def ping_ok(s, timeout=2.0):
    s.sendall(b"\xc0\x00")
    expect_kind(s, 0xD0, b"", timeout=timeout)


def disconnect_clean(s):
    try:
        s.sendall(DISCONNECT)
        time.sleep(0.12)
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


def close_quiet(s):
    try:
        s.closed
    except Exception:
        pass
    try:
        s.sendall(DISCONNECT)
    except OSError:
        pass
    try:
        s.close()
    except OSError:
        pass


def publish_qos1_acked(pub, topic, payload, pkid, retain=False):
    pub.sendall(publish_pkt(topic, payload, qos=1, retain=retain, pkid=pkid))
    expect_kind(pub, 0x40, pkid.to_bytes(2, "big"))


def publish_qos2_acked(pub, topic, payload, pkid, retain=False):
    pub.sendall(publish_pkt(topic, payload, qos=2, retain=retain, pkid=pkid))
    expect_kind(pub, 0x50, pkid.to_bytes(2, "big"))
    pub.sendall(pkt(0x62, pkid.to_bytes(2, "big")))
    expect_kind(pub, 0x70, pkid.to_bytes(2, "big"))


# ---- broker process ---------------------------------------------------------

class BrokerProc:
    def __init__(self, bin_path, data_dir, env_extra=None):
        self.bin_path = bin_path
        self.data_dir = data_dir
        self.env_extra = env_extra or {}
        self.proc = None
        self.port = None
        self.log_file = None
        self.log_path = None

    def start(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        self.port = s.getsockname()[1]
        s.close()
        env = dict(os.environ)
        env["PORT"] = str(self.port)
        if self.data_dir is not None:
            env["TIO_DATA_DIR"] = self.data_dir
        for k, v in self.env_extra.items():
            env[k] = str(v)
        fd, self.log_path = tempfile.mkstemp(prefix="persist-tio-", suffix=".log")
        self.log_file = os.fdopen(fd, "wb")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=self.log_file, stderr=subprocess.STDOUT)
        end = time.time() + 5.0
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError("broker exited during startup: " + self.tail())
            try:
                c = socket.create_connection(("127.0.0.1", self.port), timeout=0.2)
                c.close()
                time.sleep(0.12)
                return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("broker did not listen: " + self.tail())

    def tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-2000:].decode("utf-8", "replace")
        except OSError:
            return ""

    def stop_graceful(self):
        code = None
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                code = self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        elif self.proc is not None:
            code = self.proc.returncode
        self._cleanup_log()
        return code

    def kill9(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=3)
        self._cleanup_log()

    def _cleanup_log(self):
        try:
            self.log_file.close()
        except OSError:
            pass
        try:
            os.unlink(self.log_path)
        except OSError:
            pass


def with_dir(fn):
    d = tempfile.mkdtemp(prefix="tio-persist-")
    try:
        fn(d)
    finally:
        shutil.rmtree(d, ignore_errors=True)


# ---- tests ------------------------------------------------------------------

def test_retained_and_subscriptions_survive_restart(bin_path):
    def run(d):
        b = BrokerProc(bin_path, d).start()
        try:
            pub, _ = connect_session(b.port, b"pub")
            publish_qos1_acked(pub, b"r/1", b"rv1", 1, retain=True)
            publish_qos2_acked(pub, b"r/2", b"rv2", 2, retain=True)
            p1, sp = connect_session(b.port, b"p1", clean=False)
            assert sp is False
            assert subscribe_code(p1, 1, b"s/#", 1) == 1
            assert subscribe_code(p1, 2, b"s2", 2) == 2
            disconnect_clean(p1)
            close_quiet(pub)
        finally:
            b.stop_graceful()
        time.sleep(0.1)

        b2 = BrokerProc(bin_path, d).start()
        try:
            p1, sp = connect_session(b2.port, b"p1", clean=False)
            assert sp is True, "clean=0 session did not survive restart"
            pub2, _ = connect_session(b2.port, b"pub2")
            publish_qos1_acked(pub2, b"s/a", b"m1", 3)
            f1 = expect_publish(p1)
            assert f1["qos"] == 1 and f1["payload"] == b"m1" and f1["topic"] == "s/a", f1
            p1.sendall(pkt(0x40, f1["pkid"].to_bytes(2, "big")))
            publish_qos2_acked(pub2, b"s2", b"m2", 4)
            f2 = expect_publish(p1)
            assert f2["qos"] == 2 and f2["payload"] == b"m2" and f2["topic"] == "s2", f2
            p1.sendall(pkt(0x50, f2["pkid"].to_bytes(2, "big")))
            expect_kind(p1, 0x62, f2["pkid"].to_bytes(2, "big"))
            p1.sendall(pkt(0x70, f2["pkid"].to_bytes(2, "big")))

            # Retained messages survive with their stored QoS; granted 1 -> delivered at QoS 1.
            sub, _ = connect_session(b2.port, b"rsub")
            assert subscribe_code(sub, 1, b"r/#", 1) == 1
            got = {}
            for _ in range(2):
                f = expect_publish(sub)
                assert f["retain"] is True and f["qos"] == 1, f
                got[f["topic"]] = f["payload"]
                sub.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
            assert got == {"r/1": b"rv1", "r/2": b"rv2"}, got
            expect_no_publish(sub, timeout=0.3)
            close_quiet(sub)
            close_quiet(pub2)
            close_quiet(p1)
        finally:
            b2.stop_graceful()
    with_dir(run)


def test_inflight_offline_inbound_and_outbound_qos2_survive_kill9(bin_path):
    env = {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000, "TIO_MAX_INFLIGHT": 1}

    def run(d):
        b = BrokerProc(bin_path, d, env).start()
        try:
            # Clean=0 subscriber with one unacked QoS1 inflight (m1) and one waiting (m2).
            p2, _ = connect_session(b.port, b"p2", clean=False)
            assert subscribe_code(p2, 1, b"q/#", 1) == 1
            pub, _ = connect_session(b.port, b"pub")
            publish_qos1_acked(pub, b"q/x", b"m1", 1)
            f1 = expect_publish(p2)
            assert f1["qos"] == 1 and f1["dup"] is False and f1["payload"] == b"m1", f1
            pid = f1["pkid"]
            publish_qos1_acked(pub, b"q/x", b"m2", 2)
            expect_no_publish(p2, timeout=0.3)

            # Offline persistent session with two queued QoS1 messages.
            p3, _ = connect_session(b.port, b"p3", clean=False)
            assert subscribe_code(p3, 1, b"o/#", 1) == 1
            disconnect_clean(p3)
            publish_qos1_acked(pub, b"o/x", b"off1", 3)
            publish_qos1_acked(pub, b"o/x", b"off2", 4)

            # Inbound QoS2 pending (PUBREC sent, no PUBREL yet) on a clean=0 publisher.
            pubp, _ = connect_session(b.port, b"pubp", clean=False)
            pubp.sendall(publish_pkt(b"in/x", b"v", qos=2, pkid=3))
            expect_kind(pubp, 0x50, b"\x00\x03")

            # Outbound QoS2 in AwaitPubcomp state (PUBREC received, PUBREL sent, no PUBCOMP).
            p4, _ = connect_session(b.port, b"p4", clean=False)
            assert subscribe_code(p4, 1, b"z/#", 2) == 2
            publish_qos2_acked(pub, b"z/x", b"zm", 5)
            fz = expect_publish(p4)
            assert fz["qos"] == 2 and fz["dup"] is False and fz["payload"] == b"zm", fz
            zpid = fz["pkid"]
            p4.sendall(pkt(0x50, zpid.to_bytes(2, "big")))
            expect_kind(p4, 0x62, zpid.to_bytes(2, "big"))
            time.sleep(0.1)
            b.kill9()  # SIGKILL with all the state above durable
        finally:
            try:
                b.kill9()
            except Exception:
                pass

        b2 = BrokerProc(bin_path, d, env).start()
        try:
            # p2 resumes: inflight retransmitted DUP=1 same pid, then awaiting m2 after PUBACK.
            p2, sp = connect_session(b2.port, b"p2", clean=False)
            assert sp is True
            r1 = expect_publish(p2, timeout=1.5)
            assert r1["qos"] == 1 and r1["dup"] is True and r1["pkid"] == pid, (f1, r1)
            assert r1["payload"] == b"m1", r1
            expect_no_publish(p2, timeout=0.3)
            p2.sendall(pkt(0x40, pid.to_bytes(2, "big")))
            r2 = expect_publish(p2, timeout=1.5)
            assert r2["qos"] == 1 and r2["dup"] is False and r2["payload"] == b"m2", r2
            p2.sendall(pkt(0x40, r2["pkid"].to_bytes(2, "big")))

            # p3 resumes and gets both offline-queued messages in FIFO order (window=1,
            # so off2 is released only after PUBACK for off1).
            p3, sp = connect_session(b2.port, b"p3", clean=False)
            assert sp is True
            o1 = expect_publish(p3, timeout=1.5)
            assert (o1["payload"], o1["dup"]) == (b"off1", False), o1
            expect_no_publish(p3, timeout=0.25)
            p3.sendall(pkt(0x40, o1["pkid"].to_bytes(2, "big")))
            o2 = expect_publish(p3, timeout=1.5)
            assert (o2["payload"], o2["dup"]) == (b"off2", False), o2
            p3.sendall(pkt(0x40, o2["pkid"].to_bytes(2, "big")))

            # Inbound QoS2 pending: PUBREL after restart completes once and delivers to watcher.
            watch, _ = connect_session(b2.port, b"watch")
            assert subscribe_code(watch, 1, b"in/#", 1) == 1
            pubp, sp = connect_session(b2.port, b"pubp", clean=False)
            assert sp is True
            pubp.sendall(pkt(0x62, b"\x00\x03"))
            expect_kind(pubp, 0x70, b"\x00\x03")
            w = expect_publish(watch)
            assert w["payload"] == b"v" and w["qos"] == 1, w
            watch.sendall(pkt(0x40, w["pkid"].to_bytes(2, "big")))
            expect_no_publish(watch, timeout=0.3)

            # Outbound QoS2 AwaitPubcomp resumes with PUBREL only (no PUBLISH), then PUBCOMP frees it.
            p4, sp = connect_session(b2.port, b"p4", clean=False)
            assert sp is True
            expect_kind(p4, 0x62, zpid.to_bytes(2, "big"), timeout=1.5)
            expect_no_publish(p4, timeout=0.3)
            p4.sendall(pkt(0x70, zpid.to_bytes(2, "big")))
            ping_ok(p4)
            close_quiet(p2)
            close_quiet(p3)
            close_quiet(watch)
            close_quiet(pubp)
            close_quiet(p4)
        finally:
            b2.stop_graceful()
    with_dir(run)


def test_acked_messages_survive_kill9(bin_path):
    env = {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000}

    def run(d):
        b = BrokerProc(bin_path, d, env).start()
        try:
            sub, _ = connect_session(b.port, b"durable", clean=False)
            assert subscribe_code(sub, 1, b"d/#", 1) == 1
            disconnect_clean(sub)
        finally:
            pass

        total = 4
        for i in range(total):
            pub, _ = connect_session(b.port, b"pub%d" % i)
            # PUBACK must not leave before the message is durable on disk.
            publish_qos1_acked(pub, b"d/x", ("p%d" % i).encode(), i + 1)
            b.kill9()  # SIGKILL immediately after the PUBACK was observed
            if i + 1 < total:
                b = BrokerProc(bin_path, d, env).start()
                pub.close()
                continue
            b = BrokerProc(bin_path, d, env).start()
            pub.close()

        try:
            # Retained QoS1 publish, PUBACK observed, then SIGKILL.
            pubr, _ = connect_session(b.port, b"pubr")
            publish_qos1_acked(pubr, b"rr", b"keep", 9, retain=True)
            b.kill9()
        finally:
            try:
                pubr.close()
            except Exception:
                pass

        b = BrokerProc(bin_path, d, env).start()
        try:
            sub, sp = connect_session(b.port, b"durable", clean=False)
            assert sp is True
            got = []
            for _ in range(total):
                f = expect_publish(sub, timeout=2.0)
                assert f["qos"] == 1, f
                got.append(f["payload"])
                sub.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
            assert got == [b"p0", b"p1", b"p2", b"p3"], got
            r, _ = connect_session(b.port, b"rsub")
            assert subscribe_code(r, 1, b"rr", 1) == 1
            fr = expect_publish(r)
            assert fr["retain"] is True and fr["payload"] == b"keep", fr
            r.sendall(pkt(0x40, fr["pkid"].to_bytes(2, "big")))
            close_quiet(r)
            close_quiet(sub)
        finally:
            b.stop_graceful()
    with_dir(run)


def test_journal_tail_garbage_recovered_and_corrupt_snapshot_rejected(bin_path):
    def run(d):
        b = BrokerProc(bin_path, d).start()
        try:
            pub, _ = connect_session(b.port, b"pub")
            publish_qos1_acked(pub, b"tr", b"v", 1, retain=True)
            pc, _ = connect_session(b.port, b"pc", clean=False)
            assert subscribe_code(pc, 1, b"t/#", 1) == 1
            disconnect_clean(pc)
            close_quiet(pub)
        finally:
            b.kill9()  # abrupt stop; committed records must already be durable

        files = set(os.listdir(d))
        assert "journal" in files, f"expected journal in data dir, found {sorted(files)}"
        with open(os.path.join(d, "journal"), "ab") as f:
            f.write(b"\x00\xff\x13garbage tail after crash")

        b2 = BrokerProc(bin_path, d).start()
        try:
            pc, sp = connect_session(b2.port, b"pc", clean=False)
            assert sp is True, "session lost after garbage journal tail"
            pub2, _ = connect_session(b2.port, b"pub2")
            publish_qos1_acked(pub2, b"t/x", b"after", 2)
            f = expect_publish(pc)
            assert f["payload"] == b"after", f
            pc.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
            r, _ = connect_session(b2.port, b"r")
            assert subscribe_code(r, 1, b"tr", 1) == 1
            fr = expect_publish(r)
            assert fr["retain"] is True and fr["payload"] == b"v", fr
            close_quiet(r)
            close_quiet(pc)
            close_quiet(pub2)
        finally:
            b2.stop_graceful()

    with_dir(run)

    # A corrupt snapshot must fail startup loudly, never silently start empty.
    d2 = tempfile.mkdtemp(prefix="tio-persist-bad-")
    try:
        with open(os.path.join(d2, "snapshot"), "wb") as f:
            f.write(b"not a valid snapshot \x00\xff\x01\x02")
        env = dict(os.environ)
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        env["PORT"] = str(port)
        env["TIO_DATA_DIR"] = d2
        proc = subprocess.Popen([os.path.abspath(bin_path)], env=env,
                                stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        try:
            out, _ = proc.communicate(timeout=4)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.communicate()
            raise AssertionError("broker started despite a corrupt snapshot")
        assert proc.returncode != 0, (proc.returncode, out)
    finally:
        shutil.rmtree(d2, ignore_errors=True)


def test_offline_session_expiry_survives_restart(bin_path):
    env = {"TIO_SESSION_EXPIRY_MS": 2500, "TIO_RETRY_MS": 60000}

    def run(d):
        b = BrokerProc(bin_path, d, env).start()
        try:
            c1, _ = connect_session(b.port, b"exp", clean=False)
            assert subscribe_code(c1, 1, b"e/#", 1) == 1
            disconnect_clean(c1)          # offline at t=0
            time.sleep(1.5)
            c2, _ = connect_session(b.port, b"keep", clean=False)
            assert subscribe_code(c2, 1, b"k/#", 1) == 1
            disconnect_clean(c2)          # offline at t~1.6
            time.sleep(0.2)
            b.kill9()                     # both still within TTL
        finally:
            try:
                b.kill9()
            except Exception:
                pass
        time.sleep(1.0)                   # broker down; c1 offline ~3.1s, c2 ~1.5s at restart
        b2 = BrokerProc(bin_path, d, env).start()
        try:
            assert b2.port is not None
            # c1 has been offline > 2500ms; c2 only ~1.5s.
            c1, sp1 = connect_session(b2.port, b"exp", clean=False)
            assert sp1 is False, "offline expiry did not account for time while broker was down"
            c2, sp2 = connect_session(b2.port, b"keep", clean=False)
            assert sp2 is True, "unexpired persistent session lost across restart"
            # Expiry still works after recovery: disconnect keep, wait past TTL, reconnect.
            disconnect_clean(c2)
            time.sleep(2.8)
            c2b, sp2b = connect_session(b2.port, b"keep", clean=False)
            assert sp2b is False, "offline session did not expire after restart"
            close_quiet(c1)
            close_quiet(c2b)
        finally:
            b2.stop_graceful()
    with_dir(run)


def test_journal_compaction_snapshot_on_graceful_stop(bin_path):
    def run(d):
        b = BrokerProc(bin_path, d).start()
        try:
            pub, _ = connect_session(b.port, b"pub")
            for i in range(20):
                publish_qos1_acked(pub, ("c/%d" % i).encode(), ("v%d" % i).encode(), (i % 60000) + 1, retain=True)
            ps, _ = connect_session(b.port, b"ps", clean=False)
            assert subscribe_code(ps, 1, b"off/#", 1) == 1
            disconnect_clean(ps)
            close_quiet(pub)
        finally:
            code = b.stop_graceful()
        assert code == 0, f"SIGTERM graceful stop should exit 0, got {code}"
        files = sorted(os.listdir(d))
        assert "snapshot" in files, f"graceful stop should write snapshot for fast recovery, found {files}"
        jpath = os.path.join(d, "journal")
        jsize = os.path.getsize(jpath) if os.path.exists(jpath) else 0
        assert jsize <= 64, f"journal should be truncated after snapshot compaction, size={jsize}"
        b2 = BrokerProc(bin_path, d).start()
        try:
            ps, sp = connect_session(b2.port, b"ps", clean=False)
            assert sp is True
            # New writes after snapshot recovery must append to a fresh journal and survive SIGKILL.
            pub2, _ = connect_session(b2.port, b"pub2")
            publish_qos1_acked(pub2, b"c/new", b"vnew", 100, retain=True)
            publish_qos1_acked(pub2, b"off/x", b"voff", 101)
            b2.kill9()
        finally:
            try:
                b2.kill9()
            except Exception:
                pass
        b3 = BrokerProc(bin_path, d).start()
        try:
            ps, sp = connect_session(b3.port, b"ps", clean=False)
            assert sp is True
            foff = expect_publish(ps)
            assert foff["payload"] == b"voff" and foff["topic"] == "off/x", foff
            ps.sendall(pkt(0x40, foff["pkid"].to_bytes(2, "big")))
            r, _ = connect_session(b3.port, b"r")
            assert subscribe_code(r, 1, b"c/#", 1) == 1
            got = {}
            for _ in range(21):
                f = expect_publish(r)
                assert f["retain"] is True and f["qos"] == 1, f
                got[f["topic"]] = f["payload"]
                r.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
            expect_no_publish(r, timeout=0.3)
            want = {("c/%d" % i): ("v%d" % i).encode() for i in range(20)}
            want["c/new"] = b"vnew"
            assert got == want, got
            close_quiet(r)
            close_quiet(ps)
        finally:
            b3.stop_graceful()
    with_dir(run)


def test_after_torn_tail_recovery_new_records_are_durable(bin_path):
    def run(d):
        b = BrokerProc(bin_path, d).start()
        try:
            pub, _ = connect_session(b.port, b"pub")
            publish_qos1_acked(pub, b"a", b"1", 1, retain=True)
            sub, _ = connect_session(b.port, b"ps", clean=False)
            assert subscribe_code(sub, 1, b"x/#", 1) == 1
            disconnect_clean(sub)
            close_quiet(pub)
        finally:
            b.kill9()
        with open(os.path.join(d, "journal"), "ab") as f:
            f.write(b"\x00\xff\x13torn tail")
        b2 = BrokerProc(bin_path, d).start()
        try:
            pub, _ = connect_session(b2.port, b"pub2")
            # New writes after recovery must be readable on the next restart, which requires the
            # torn tail to have been fenced/truncated rather than appended after.
            publish_qos1_acked(pub, b"a", b"2", 2, retain=True)
            publish_qos1_acked(pub, b"x/y", b"offline-new", 3)
            b2.kill9()
        finally:
            try:
                b2.kill9()
            except Exception:
                pass
        b3 = BrokerProc(bin_path, d).start()
        try:
            sub, sp = connect_session(b3.port, b"ps", clean=False)
            assert sp is True, "session lost after torn-tail recovery + second crash"
            f = expect_publish(sub)
            assert f["payload"] == b"offline-new", f
            sub.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
            r, _ = connect_session(b3.port, b"r")
            assert subscribe_code(r, 1, b"a", 1) == 1
            fr = expect_publish(r)
            assert fr["retain"] is True and fr["payload"] == b"2", fr
            r.sendall(pkt(0x40, fr["pkid"].to_bytes(2, "big")))
            close_quiet(r)
            close_quiet(sub)
        finally:
            b3.stop_graceful()
    with_dir(run)


port_holder = [None]
proc_holder = [None]


def test_kill9_storm_no_acked_message_lost(bin_path):
    """Pipeline QoS1 publishes, SIGKILL after an arbitrary number of PUBACKs, restart, and assert
    every message the broker acknowledged is still in the offline persistent session's queue."""
    env = {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000, "TIO_MAX_QUEUED_BYTES": 8388608,
           "TIO_MAX_STORED_BYTES": 33554432}

    def one_round(d, round_no):
        total = 40
        sub, _ = connect_session(port_holder[0], b"storm", clean=False)
        assert subscribe_code(sub, 1, b"st/#", 1) == 1
        disconnect_clean(sub)
        pub, _ = connect_session(port_holder[0], b"stormpub%d" % round_no)
        acked = []
        sent = 0
        # Send all 40 with ids 1..40, read acks until a random-ish stop point, then SIGKILL.
        for i in range(total):
            pub.sendall(publish_pkt(b"st/x", ("r%d-%d" % (round_no, i)).encode(), qos=1, pkid=i + 1))
            sent += 1
        stop_after = 7 + (round_no * 11) % 25
        while len(acked) < stop_after:
            st, kind, body = recv_packet(pub, timeout=2.0)
            if st != "pkt":
                break
            assert kind == 0x40, (kind, body)
            acked.append(int.from_bytes(body, "big"))
        proc_holder[0].kill9()
        try:
            pub.close()
        except OSError:
            pass
        proc_holder[0] = BrokerProc(bin_path, d, env).start()
        port_holder[0] = proc_holder[0].port
        sub, sp = connect_session(port_holder[0], b"storm", clean=False)
        assert sp is True
        got = set()
        while True:
            st, kind, body = recv_packet(sub, timeout=0.5)
            if st != "pkt":
                break
            f = parse_publish(kind, body)
            assert f["qos"] == 1, f
            got.add(f["payload"])
            sub.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
        for pid in acked:
            expect = ("r%d-%d" % (round_no, pid - 1)).encode()
            assert expect in got, f"acked message {expect} lost after kill -9 (acked={len(acked)})"
        close_quiet(sub)
        return len(acked)

    def run(d):
        port_holder[0] = None
        proc_holder[0] = BrokerProc(bin_path, d, env).start()
        port_holder[0] = proc_holder[0].port
        try:
            total_acked = 0
            for rnd in range(4):
                total_acked += one_round(d, rnd)
            assert total_acked >= 28, total_acked
        finally:
            proc_holder[0].stop_graceful()
    with_dir(run)


def test_online_journal_compaction_keeps_journal_bounded(bin_path):
    """Large durable state + repeated writes must trigger online compaction (snapshot +
    journal truncation) without SIGTERM, keeping the journal bounded and recoverable."""
    env = {"TIO_SESSION_EXPIRY_MS": 60000, "TIO_RETRY_MS": 60000,
           "TIO_MAX_RETAINED_BYTES": 8388608, "TIO_MAX_STORED_BYTES": 16777216,
           "TIO_MAX_QUEUED_BYTES": 4194304}

    def run(d):
        b = BrokerProc(bin_path, d, env).start()
        try:
            ps, _ = connect_session(b.port, b"ps", clean=False)
            assert subscribe_code(ps, 1, b"z/#", 1) == 1
            disconnect_clean(ps)
            pub, _ = connect_session(b.port, b"pub")
            payload_unit = b"p" * 65536
            for i in range(8):
                publish_qos1_acked(pub, b"z/%d" % i, payload_unit + bytes([48 + i]), i + 1, retain=True)
            close_quiet(pub)
            time.sleep(0.4)
            files = os.listdir(d)
            assert "snapshot" in files, f"online compaction should create snapshot after >1 MiB journal, files={sorted(files)}"
            jsize = os.path.getsize(os.path.join(d, "journal")) if "journal" in files else 0
            assert jsize < 2 * 1024 * 1024, f"journal not compacted online: {jsize} bytes"
            b.kill9()
        finally:
            try:
                b.kill9()
            except Exception:
                pass
        b2 = BrokerProc(bin_path, d, env).start()
        try:
            # Offline persistent session still has all 8 queued messages FIFO.
            ps, sp = connect_session(b2.port, b"ps", clean=False)
            assert sp is True
            got = []
            for _ in range(8):
                f = expect_publish(ps, timeout=2.0)
                assert f["qos"] == 1 and len(f["payload"]) == 65537, (f["topic"], len(f["payload"]))
                got.append((f["topic"], f["payload"][-1]))
                ps.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
            assert got == [(("z/%d" % i), 48 + i) for i in range(8)], got
            # Retained messages all recovered with payload intact.
            r, _ = connect_session(b2.port, b"r")
            assert subscribe_code(r, 1, b"z/#", 1) == 1
            seen = {}
            for _ in range(8):
                f = expect_publish(r, timeout=2.0)
                assert f["retain"] is True and f["qos"] == 1, f
                assert len(f["payload"]) == 65537, len(f["payload"])
                seen[f["topic"]] = f["payload"][-1]
                r.sendall(pkt(0x40, f["pkid"].to_bytes(2, "big")))
            expect_no_publish(r, timeout=0.3)
            assert seen == {("z/%d" % i): 48 + i for i in range(8)}, seen
            close_quiet(r)
            close_quiet(ps)
        finally:
            b2.stop_graceful()
    with_dir(run)


TESTS = [
    ("retained and subscriptions survive restart", test_retained_and_subscriptions_survive_restart),
    ("inflight/offline/qos2 states survive kill -9", test_inflight_offline_inbound_and_outbound_qos2_survive_kill9),
    ("acked messages survive kill -9 (sync before ack)", test_acked_messages_survive_kill9),
    ("journal tail garbage recovered, corrupt snapshot rejected", test_journal_tail_garbage_recovered_and_corrupt_snapshot_rejected),
    ("offline session expiry survives restart", test_offline_session_expiry_survives_restart),
    ("graceful stop compacts to snapshot", test_journal_compaction_snapshot_on_graceful_stop),
    ("torn tail fenced: later records durable", test_after_torn_tail_recovery_new_records_are_durable),
    ("kill -9 storm: no acked message lost", test_kill9_storm_no_acked_message_lost),
    ("online journal compaction keeps journal bounded", test_online_journal_compaction_keeps_journal_bounded),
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
            print(f"ok: persistence/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: persistence/{name}: {type(e).__name__}: {e}")
    print(f"persistence: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
