#!/usr/bin/env python3
"""Persistence fault injection gate (Linux / LD_PRELOAD, run via scripts/verify-faults.sh).

Uses tests/faults/fault_shim.c to make targeted file operations fail with EIO/ENOSPC
and verifies fail-closed durability:
  1. journal write EIO: a QoS1 retained PUBLISH must NOT get PUBACK; broker exits
     non-zero; restart is healthy and the uncommitted retained message is absent.
  2. journal fsync ENOSPC: a QoS1 retained PUBLISH must NOT get PUBACK; broker exits
     non-zero; restart is healthy (retained may be absent or the same value).
  3. snapshot rename ENOSPC on SIGTERM: graceful exit fails non-zero, journal is not
     truncated; restart recovers previously acknowledged retained + persistent session.

Usage:
    python3 tests/faults/fs_faults.py [--bin ./tio]
"""
import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(ROOT, "tests", "obs"))
from obs_broker import (  # noqa: E402
    connect_pkt, pkt, field, enc_rem, read_packet_safe, parse_publish,
    open_mqtt, expect_connack_refused, subscribe, disconnect_clean, close_quiet,
    ping_ok, publish_pkt,
)


def build_shim(tmpdir):
    src = os.path.join(HERE, "fault_shim.c")
    out = os.path.join(tmpdir, "libfault.so")
    r = subprocess.run(["cc", "-shared", "-fPIC", "-O2", "-o", out, src, "-ldl"],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError("cannot build fault shim: " + r.stderr)
    return out


class FaultBroker:
    def __init__(self, bin_path, data_dir, shim=None, fi=None):
        self.bin_path = bin_path
        self.data_dir = data_dir
        self.shim = shim
        self.fi = fi or {}
        self.port = self._free_port()
        self.proc = None
        self.log_path = None
        self.log_file = None

    @staticmethod
    def _free_port():
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        p = s.getsockname()[1]
        s.close()
        return p

    def start(self, timeout=6.0):
        env = dict(os.environ)
        env["PORT"] = str(self.port)
        env["TIO_DATA_DIR"] = self.data_dir
        env["TIO_LOG_LEVEL"] = "error"
        if self.shim:
            env["LD_PRELOAD"] = self.shim
        for k, v in self.fi.items():
            env[k] = str(v)
        fd, self.log_path = tempfile.mkstemp(prefix="fault-tio-", suffix=".log")
        self.log_file = os.fdopen(fd, "wb")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=self.log_file, stderr=subprocess.STDOUT)
        end = time.time() + timeout
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(f"broker exited during startup ({self.proc.returncode}): {self.tail()}")
            try:
                c = socket.create_connection(("127.0.0.1", self.port), timeout=0.15)
                c.close()
                time.sleep(0.08)
                return self
            except OSError:
                time.sleep(0.05)
        raise RuntimeError("broker did not listen: " + self.tail())

    def tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-3000:].decode("utf-8", "replace")
        except OSError:
            return ""

    def wait_exit(self, timeout=3.0):
        try:
            return self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired:
            self.kill()
            raise AssertionError("broker did not exit after persistence fault: " + self.tail())

    def kill(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.kill()
            self.proc.wait(timeout=3)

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


def read_until_closed_or(s, timeout=1.0):
    """Collect raw bytes until EOF/timeout; returns (bytes, closed)."""
    s.settimeout(0.1)
    data = b""
    closed = False
    end = time.time() + timeout
    while time.time() < end:
        try:
            chunk = s.recv(4096)
        except socket.timeout:
            continue
        except (ConnectionResetError, BrokenPipeError, OSError):
            closed = True
            break
        if not chunk:
            closed = True
            break
        data += chunk
    return data, closed


def test_journal_write_fails_before_ack(bin_path, shim, tmpdir):
    data_dir = tempfile.mkdtemp(prefix="tio-fi-write-", dir=tmpdir)
    b = FaultBroker(bin_path, data_dir, shim, {
        "TIO_FI_PATH": "journal", "TIO_FI_OP": "write",
        "TIO_FI_ERRNO": "5", "TIO_FI_SKIP": "0",
    }).start()
    try:
        c, body = open_mqtt(b.port, "fiw", clean=True)
        assert body == b"\x00\x00"
        # QoS1 retained publish: first durable state change -> journal write fails
        c.sendall(pkt(0x33, field(b"r/1") + b"\x00\x01" + b"hello"))
        data, closed = read_until_closed_or(c, timeout=1.5)
        assert closed, f"connection should close on persistence failure, got {data.hex()}"
        assert b"\x40" not in data, f"PUBACK must not be sent before durable write: {data.hex()}"
        close_quiet(c)
        code = b.wait_exit()
        assert code != 0, f"broker should exit non-zero on journal write failure, got {code}"
        assert "persistence" in b.tail().lower(), b.tail()
    finally:
        b.stop()
    # Restart without faults: healthy and the uncommitted retained message is absent.
    b2 = FaultBroker(bin_path, data_dir).start()
    try:
        sub, _ = open_mqtt(b2.port, "fiw-sub", clean=True)
        assert subscribe(sub, 1, "r/#", 1) == [1]
        st, k, body = read_packet_safe(sub, timeout=0.35)
        assert st == "timeout", f"uncommitted retained message must be absent: {st} {k} {body}"
        # Publishing the same retained message now works end-to-end.
        pub, _ = open_mqtt(b2.port, "fiw-pub", clean=True)
        pub.sendall(pkt(0x33, field(b"r/1") + b"\x00\x02" + b"hello"))
        st, k, body = read_packet_safe(pub, timeout=1.5)
        assert (st, k, body) == ("pkt", 0x40, b"\x00\x02"), (st, k, body)
        disconnect_clean(pub)
        disconnect_clean(sub)
    finally:
        b2.stop()


def test_journal_fsync_fails_before_ack(bin_path, shim, tmpdir):
    data_dir = tempfile.mkdtemp(prefix="tio-fi-fsync-", dir=tmpdir)
    b = FaultBroker(bin_path, data_dir, shim, {
        "TIO_FI_PATH": "journal", "TIO_FI_OP": "fsync",
        "TIO_FI_ERRNO": "28", "TIO_FI_SKIP": "0",
    }).start()
    try:
        c, body = open_mqtt(b.port, "fif", clean=True)
        assert body == b"\x00\x00"
        c.sendall(pkt(0x33, field(b"r/2") + b"\x00\x01" + b"world"))
        data, closed = read_until_closed_or(c, timeout=1.5)
        assert closed, f"connection should close on fsync failure, got {data.hex()}"
        assert b"\x40" not in data, f"PUBACK must not be sent before fsync: {data.hex()}"
        close_quiet(c)
        code = b.wait_exit()
        assert code != 0, f"broker should exit non-zero on fsync failure, got {code}"
        assert "persistence" in b.tail().lower(), b.tail()
    finally:
        b.stop()
    # Restart healthy; the frame may have reached the page cache before fsync failed, so
    # retained state may be absent or exactly the same value (never corrupted).
    b2 = FaultBroker(bin_path, data_dir).start()
    try:
        sub, _ = open_mqtt(b2.port, "fif-sub", clean=True)
        assert subscribe(sub, 1, "r/#", 1) == [1]
        st, k, body = read_packet_safe(sub, timeout=0.4)
        if st == "pkt":
            assert (k & 0xF0) == 0x30, (k, body)
            m = parse_publish(k, body)
            assert m["topic"] == "r/2" and m["payload"] == b"world" and (k & 1) == 1, (k, m)
            sub.sendall(pkt(0x40, m["pkid"].to_bytes(2, "big")))
        else:
            assert st == "timeout", (st, k, body)
        ping_ok(sub)
        disconnect_clean(sub)
    finally:
        b2.stop()


def test_snapshot_rename_enospc_on_sigterm_preserves_state(bin_path, shim, tmpdir):
    data_dir = tempfile.mkdtemp(prefix="tio-fi-snap-", dir=tmpdir)
    b = FaultBroker(bin_path, data_dir, shim, {
        "TIO_FI_PATH": "snapshot", "TIO_FI_OP": "rename",
        "TIO_FI_ERRNO": "28", "TIO_FI_SKIP": "0",
    }).start()
    try:
        pub, _ = open_mqtt(b.port, "fis-pub", clean=True)
        pub.sendall(pkt(0x33, field(b"r/keep") + b"\x00\x01" + b"keep-me"))
        st, k, body = read_packet_safe(pub, timeout=1.5)
        assert (st, k, body) == ("pkt", 0x40, b"\x00\x01"), (st, k, body)
        disconnect_clean(pub)
        ps, _ = open_mqtt(b.port, "fis-ps", clean=False)
        assert subscribe(ps, 1, "p/#", 1) == [1]
        disconnect_clean(ps)
        # SIGTERM triggers compaction: rename(snapshot) fails with ENOSPC.
        b.proc.terminate()
        code = b.wait_exit(timeout=4.0)
        assert code != 0, f"SIGTERM compaction failure must exit non-zero, got {code}"
        assert "persistence" in b.tail().lower(), b.tail()
    finally:
        b.stop()
    # Journal must still be intact: restart without fault recovers acked state.
    b2 = FaultBroker(bin_path, data_dir).start()
    try:
        ps, body = open_mqtt(b2.port, "fis-ps", clean=False)
        assert body == b"\x01\x00", ("persistent session lost across failed snapshot", body)
        sub, _ = open_mqtt(b2.port, "fis-sub", clean=True)
        assert subscribe(sub, 1, "r/#", 1) == [1]
        st, k, body = read_packet_safe(sub, timeout=1.5)
        assert st == "pkt" and (k & 0xF0) == 0x30, (st, k, body)
        m = parse_publish(k, body)
        assert m["topic"] == "r/keep" and m["payload"] == b"keep-me" and (k & 1) == 1, (k, m)
        sub.sendall(pkt(0x40, m["pkid"].to_bytes(2, "big")))
        disconnect_clean(sub)
        disconnect_clean(ps)
    finally:
        b2.stop()


TESTS = [
    ("journal write failure withholds PUBACK and exits", test_journal_write_fails_before_ack),
    ("journal fsync failure withholds PUBACK and exits", test_journal_fsync_fails_before_ack),
    ("snapshot rename ENOSPC on SIGTERM preserves journal", test_snapshot_rename_enospc_on_sigterm_preserves_state),
]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    args = ap.parse_args()
    if sys.platform != "linux":
        print("SKIP: fault injection tests require Linux LD_PRELOAD (run via scripts/verify-faults.sh)")
        return 2
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    tmpdir = tempfile.mkdtemp(prefix="tio-faults-")
    failed = 0
    try:
        shim = build_shim(tmpdir)
        for name, fn in TESTS:
            try:
                fn(args.bin, shim, tmpdir)
                print(f"ok: faults/{name}")
            except Exception as e:
                failed += 1
                print(f"FAIL: faults/{name}: {type(e).__name__}: {e}")
        print(f"faults: {len(TESTS)} checks, {failed} failed")
        return 1 if failed else 0
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


if __name__ == "__main__":
    sys.exit(main())
