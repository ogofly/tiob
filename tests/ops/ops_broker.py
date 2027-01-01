#!/usr/bin/env python3
"""Gatekeeper acceptance test for P5a: config file, listen address, closing timeout, SIGTERM.

Black-box over raw MQTT 3.1.1 sockets.

Usage:
    python3 tests/ops/ops_broker.py [--bin ./tio]

Contract under test:
  - TIO_CONFIG=<path> loads a `key = value` config file (`#` full-line comments and blank
    lines ignored; whitespace around key/value trimmed):
      listen = <ipv4|ipv6-literal>:<port>   (e.g. 127.0.0.1:1883, 0.0.0.0:1883, [::1]:1883)
      data_dir, users_file, acl_file, allow_anonymous, closing_timeout_ms,
      max_packet, max_outbox, max_inbox, max_sessions, max_subscriptions, max_retained,
      max_retained_bytes, max_stored_bytes, max_inflight, retry_ms, max_queued_bytes,
      session_expiry_ms, max_offline_sessions
    Unknown keys, malformed lines, invalid values, missing/unreadable file => startup fails
    loudly (non-zero exit, message). Empty/unset TIO_CONFIG = built-in defaults.
  - Precedence: environment > config file > defaults. Non-empty env vars override the config
    key: TIO_LISTEN overrides `listen`; PORT overrides only the port part of the effective
    listen address; TIO_DATA_DIR/TIO_USERS_FILE/TIO_ACL_FILE/TIO_ALLOW_ANONYMOUS/
    TIO_CLOSING_TIMEOUT_MS and the TIO_MAX_*/TIO_RETRY_MS/TIO_SESSION_EXPIRY_MS variables
    override their config keys. Empty env values count as unset (do not override config).
  - Without TIO_CONFIG the broker still listens on 127.0.0.1:$PORT (default 1883).
  - closing_timeout_ms (env TIO_CLOSING_TIMEOUT_MS, default >= 5000): a connection the broker
    marked for closing (outbox overflow) that cannot flush within this time is force-closed
    and its session slot/FD freed even if the peer never reads.
  - SIGTERM shuts down cleanly with exit code 0 in memory-only mode too.
"""
import argparse
import os
import shutil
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


def connect_pkt(cid, clean=True, keepalive=60):
    return pkt(0x10, field(b"MQTT") + bytes([4, 2 if clean else 0]) + keepalive.to_bytes(2, "big") + field(cid))


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def publish_pkt(topic, payload=b"", qos=0):
    return pkt(0x30 | (qos << 1), field(topic) + payload)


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


def wait_port(port, timeout=4.0, host="127.0.0.1"):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = socket.create_connection((host, port), timeout=0.2)
            c.close()
            return True
        except OSError:
            time.sleep(0.05)
    return False


class Broker:
    def __init__(self, bin_path, env_extra=None, port=None, inject_port=True):
        self.bin_path = bin_path
        self.env_extra = env_extra or {}
        self.port = port if port is not None else free_port()
        self.inject_port = inject_port
        self.proc = None
        self.log_path = None
        self.log_file = None

    def start(self, expect_fail=False):
        env = dict(os.environ)
        env.pop("PORT", None)
        env.pop("TIO_CONFIG", None)
        if self.inject_port:
            env["PORT"] = str(self.port)
        for k, v in self.env_extra.items():
            if v is None:
                env.pop(k, None)
            else:
                env[k] = str(v)
        fd, self.log_path = tempfile.mkstemp(prefix="ops-tio-", suffix=".log")
        self.log_file = os.fdopen(fd, "wb")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=self.log_file, stderr=subprocess.STDOUT)
        if expect_fail:
            try:
                self.proc.wait(timeout=4.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
                raise AssertionError("broker started despite invalid config: " + self.tail())
            return self.proc.returncode, self.tail()
        end = time.time() + 5.0
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(f"broker exited during startup (code {self.proc.returncode}): " + self.tail())
            if wait_port(self.port, timeout=0.1):
                time.sleep(0.08)
                return self
        raise RuntimeError("broker did not listen: " + self.tail())

    def tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-2000:].decode("utf-8", "replace")
        except OSError:
            return ""

    def stop(self):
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
        try:
            self.log_file.close()
        except OSError:
            pass
        try:
            os.unlink(self.log_path)
        except OSError:
            pass
        return code


def connect_ok(port, cid, clean=True, timeout=2.0):
    end = time.time() + timeout
    last = None
    while True:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        except OSError as e:
            last = repr(e)
            if time.time() >= end:
                raise AssertionError(f"connect failed: {last}")
            time.sleep(0.05)
            continue
        s.sendall(connect_pkt(cid, clean=clean))
        st, k, b = recv_packet(s, timeout=1.5)
        last = (st, k, b)
        if st == "pkt" and k == 0x20 and b == b"\x00\x00":
            return s
        s.close()
        if time.time() >= end:
            raise AssertionError((cid, last))
        time.sleep(0.05)


def subscribe_ok(s, filt="ops/#", qos=0, pkid=1):
    s.sendall(subscribe_pkt(pkid, filt, qos))
    st, k, b = recv_packet(s)
    assert st == "pkt" and k == 0x90, (st, k, b)
    assert b[:2] == pkid.to_bytes(2, "big"), b
    assert b[2] == qos, b


def close_quiet(s):
    try:
        s.close()
    except OSError:
        pass


def ping_ok(s, timeout=2.0):
    try:
        s.sendall(b"\xc0\x00")
    except OSError as e:
        raise AssertionError(f"send ping failed: {e}")
    st, k, b = recv_packet(s, timeout=timeout)
    assert (st, k, b) == ("pkt", 0xD0, b""), (st, k, b)


def write_config(path, text):
    with open(path, "w") as f:
        f.write(text)


# ---- tests ------------------------------------------------------------------

def test_config_sets_listen_and_limits_and_env_overrides(bin_path):
    d = tempfile.mkdtemp(prefix="tio-ops-")
    try:
        port = free_port()
        port_b = free_port()
        cfg = os.path.join(d, "tio.conf")
        write_config(cfg, f"""# tio broker config
listen = 127.0.0.1:{port}

max_sessions = 2
session_expiry_ms = 60000
retry_ms = 60000
closing_timeout_ms = 1000
allow_anonymous = 1
""")
        b = Broker(bin_path, {"TIO_CONFIG": cfg}, port=port, inject_port=False)
        b.start()
        try:
            c1 = connect_ok(port, b"c1")
            c2 = connect_ok(port, b"c2")
            # third session over configured max_sessions=2 is closed without CONNACK
            c3 = socket.create_connection(("127.0.0.1", port), timeout=2.0)
            c3.sendall(connect_pkt(b"c3"))
            st, k, body = recv_packet(c3, timeout=1.0)
            assert st == "closed", f"third session over configured cap must close, got {st} {k} {body}"
            close_quiet(c3)
            close_quiet(c1)
            close_quiet(c2)
        finally:
            b.stop()

        # PORT env overrides only the port part of config `listen`.
        b = Broker(bin_path, {"TIO_CONFIG": cfg, "PORT": port_b}, port=port_b)
        b.start()
        try:
            s = connect_ok(port_b, b"envport")
            close_quiet(s)
        finally:
            b.stop()

        # TIO_MAX_SESSIONS env overrides config max_sessions=2.
        b = Broker(bin_path, {"TIO_CONFIG": cfg, "TIO_MAX_SESSIONS": 1}, port=port, inject_port=False)
        b.start()
        try:
            c1 = connect_ok(port, b"e1")
            c2 = socket.create_connection(("127.0.0.1", port), timeout=2.0)
            c2.sendall(connect_pkt(b"e2"))
            st, k, body = recv_packet(c2, timeout=1.0)
            assert st == "closed", f"env max_sessions override not applied: {st} {k} {body}"
            close_quiet(c2)
            close_quiet(c1)
        finally:
            b.stop()

        # TIO_LISTEN env overrides the whole listen address.
        port_c = free_port()
        b = Broker(bin_path, {"TIO_CONFIG": cfg, "TIO_LISTEN": f"127.0.0.1:{port_c}"},
                   port=port_c, inject_port=False)
        b.start()
        try:
            s = connect_ok(port_c, b"envlisten")
            close_quiet(s)
        finally:
            b.stop()
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_listen_any_addr_and_invalid_configs_fail_startup(bin_path):
    d = tempfile.mkdtemp(prefix="tio-ops-")
    try:
        port = free_port()
        cfg = os.path.join(d, "any.conf")
        write_config(cfg, f"listen = 0.0.0.0:{port}\n")
        b = Broker(bin_path, {"TIO_CONFIG": cfg}, port=port, inject_port=False)
        b.start()
        try:
            s = connect_ok(port, b"any")
            close_quiet(s)
        finally:
            b.stop()

        bad_configs = {
            "unknown_key": "nonsense_key = 1\n",
            "no_equals": "listen 127.0.0.1:1883\n",
            "empty_key": "= 1\n",
            "empty_value": "max_sessions =\n",
            "bad_listen": "listen = nope\n",
            "listen_port_zero": "listen = 127.0.0.1:0\n",
            "listen_port_big": "listen = 127.0.0.1:70000\n",
            "bad_int": "max_sessions = abc\n",
            "zero_int": "max_sessions = 0\n",
            "bad_bool": "allow_anonymous = 2\n",
            "bad_closing": "closing_timeout_ms = 0\n",
            "bad_limit_key_int": "max_packet = 12x\n",
        }
        for name, text in bad_configs.items():
            p = os.path.join(d, name + ".conf")
            write_config(p, text)
            br = Broker(bin_path, {"TIO_CONFIG": p}, port=free_port(), inject_port=False)
            code, tail = br.start(expect_fail=True)
            assert code != 0 and tail.strip(), (name, code, tail)

        # missing config file
        br = Broker(bin_path, {"TIO_CONFIG": os.path.join(d, "missing.conf")}, port=free_port(), inject_port=False)
        code, tail = br.start(expect_fail=True)
        assert code != 0 and tail.strip(), ("missing", code, tail)

        # invalid TIO_LISTEN env
        br = Broker(bin_path, {"TIO_LISTEN": "not-an-addr"}, port=free_port(), inject_port=False)
        code, tail = br.start(expect_fail=True)
        assert code != 0 and tail.strip(), ("bad TIO_LISTEN", code, tail)

        # busy port fails loudly
        p = free_port()
        first = Broker(bin_path, {"TIO_CONFIG": os.path.join(d, "busy.conf")}, port=p, inject_port=False)
        write_config(os.path.join(d, "busy.conf"), f"listen = 127.0.0.1:{p}\n")
        first.start()
        try:
            second = Broker(bin_path, {"TIO_CONFIG": os.path.join(d, "busy.conf")}, port=p, inject_port=False)
            code, tail = second.start(expect_fail=True)
            assert code != 0 and tail.strip(), ("busy port", code, tail)
        finally:
            first.stop()
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_closing_timeout_frees_stuck_connection_slot(bin_path):
    port = free_port()
    env = {
        "TIO_MAX_SESSIONS": 2,
        "TIO_MAX_OUTBOX": 4096,
        "TIO_CLOSING_TIMEOUT_MS": 300,
        "TIO_RETRY_MS": 60000,
    }
    b = Broker(bin_path, env, port=port)
    b.start()
    try:
        # Stalled subscriber: tiny receive buffer, never reads after SUBACK.
        stalled = socket.socket()
        stalled.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1024)
        stalled.settimeout(3.0)
        stalled.connect(("127.0.0.1", port))
        stalled.sendall(connect_pkt(b"stalled", clean=True))
        st, k, body = recv_packet(stalled, timeout=2.0)
        assert (st, k, body) == ("pkt", 0x20, b"\x00\x00"), (st, k, body)
        stalled.sendall(subscribe_pkt(1, b"g/#", 0))
        st, k, body = recv_packet(stalled, timeout=2.0)
        assert (st, k, body) == ("pkt", 0x90, b"\x00\x01\x00"), (st, k, body)

        pub = connect_ok(port, b"flood")
        # Both session slots are now occupied; a probe is refused.
        probe = socket.create_connection(("127.0.0.1", port), timeout=2.0)
        probe.sendall(connect_pkt(b"probe0", clean=True))
        st, k, body = recv_packet(probe, timeout=1.0)
        assert st == "closed", f"expected session cap to refuse probe, got {st} {k} {body}"
        close_quiet(probe)

        # Flood enough 1 KB QoS0 messages to overflow the stalled outbox and fill the socket.
        payload = b"z" * 1000
        frame = publish_pkt("g/x", payload, qos=0)
        for i in range(4000):
            pub.sendall(frame)
            if i % 50 == 49:
                time.sleep(0.001)
        # Publisher must stay alive through the flood.
        ping_ok(pub)

        # Within closing_timeout_ms (+ slack) the stuck connection is force-closed and its
        # session slot is freed, even though the stalled peer never read anything.
        deadline = time.time() + 4.0
        connected = None
        while time.time() < deadline:
            try:
                pr = connect_ok(port, b"probe1", clean=True, timeout=0.4)
                connected = pr
                break
            except Exception:
                time.sleep(0.05)
        assert connected is not None, "stuck connection was not force-closed (session slot still held)"
        ping_ok(pub)
        ping_ok(connected)
        close_quiet(connected)
        close_quiet(pub)

        # Drain whatever the stalled socket buffered; it must end up closed/reset.
        ended = False
        end = time.time() + 3.0
        while time.time() < end:
            st, k, body = recv_packet(stalled, timeout=0.4)
            if st in ("closed",):
                ended = True
                break
            if st == "timeout":
                continue
        close_quiet(stalled)
        assert ended, "stalled peer never observed connection close"
    finally:
        b.stop()


def test_sigterm_exits_zero_memory_mode(bin_path):
    port = free_port()
    b = Broker(bin_path, {}, port=port)
    b.start()
    s = connect_ok(port, b"term")
    close_quiet(s)
    t0 = time.time()
    code = b.stop()
    dt = time.time() - t0
    assert code == 0, f"SIGTERM in memory-only mode must exit 0, got {code}"
    assert dt < 3.0, f"shutdown too slow: {dt:.2f}s"
    # Listener is really gone.
    try:
        socket.create_connection(("127.0.0.1", port), timeout=0.5).close()
    except OSError:
        pass
    else:
        raise AssertionError("port still accepting after SIGTERM")


TESTS = [
    ("config sets listen/limits and env overrides", test_config_sets_listen_and_limits_and_env_overrides),
    ("listen 0.0.0.0 and invalid configs fail startup", test_listen_any_addr_and_invalid_configs_fail_startup),
    ("closing timeout frees stuck connection slot", test_closing_timeout_frees_stuck_connection_slot),
    ("SIGTERM exits 0 in memory mode", test_sigterm_exits_zero_memory_mode),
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
            print(f"ok: ops/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: ops/{name}: {type(e).__name__}: {e}")
    print(f"ops: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
