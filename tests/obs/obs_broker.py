#!/usr/bin/env python3
"""Gatekeeper acceptance test for P5b: structured logs and Prometheus metrics endpoint.

Black-box over raw MQTT 3.1.1 sockets + HTTP GET.

Usage:
    python3 tests/obs/obs_broker.py [--bin ./tio]

Contract under test:
  - Structured log lines on stderr, logfmt:
      ts=<unix_ms> level=<debug|info|warn|error> event=<name> key=value ...
    Events:
      listen   info:  addr=<ip:port>
      connect  info:  client_id=<id> username=<name|-> clean=<0|1> session_present=<0|1>
      disconnect info: client_id=<id> reason=<clean|eof|keepalive|takeover|error|closing_timeout>
      auth_fail warn: username=<name|-> reason=<bad_credentials|anonymous_denied>
      acl_deny warn:  action=<publish|subscribe|will> user=<name|-> topic=<topic-or-filter>
    TIO_LOG_LEVEL selects minimum level (default info); invalid value fails startup.
    Never log passwords or credential bytes.
  - TIO_METRICS_LISTEN=<ipv4>:<port> (unset/empty disabled; invalid or busy fails startup)
    serves HTTP/1.0-style `GET /metrics` -> 200 text/plain; version=0.0.4 body with
    Prometheus text metrics (comments allowed), other paths -> 404, and is non-blocking
    (a slow/partial HTTP client must not stall MQTT or other scrapes).
    Metrics:
      tio_uptime_seconds (gauge)
      tio_connections_total (counter of successful MQTT CONNECT handshakes)
      tio_connections_connected (gauge, currently connected MQTT clients)
      tio_sessions_offline (gauge, persistent offline sessions)
      tio_subscriptions (gauge, active subscriptions online+offline)
      tio_retained_messages (gauge), tio_retained_bytes (gauge: topic+payload bytes)
      tio_stored_bytes (gauge)
      tio_messages_received_total (accepted inbound PUBLISH packets)
      tio_messages_sent_total (outbound PUBLISH deliveries incl. per matching subscription)
      tio_bytes_received_total, tio_bytes_sent_total (MQTT socket bytes)
"""
import argparse
import hashlib
import os
import re
import shutil
import socket
import subprocess
import sys
import tempfile
import time

# ---- raw MQTT helpers -------------------------------------------------------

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


def connect_pkt(cid, clean=True, keepalive=60, username=None, password=None, will=None):
    flags = 0x02 if clean else 0
    payload = field(cid)
    if will is not None:
        wtopic, wpayload = will
        flags |= 0x04
        payload += field(wtopic) + field(wpayload)
    if username is not None:
        flags |= 0x80
        payload += field(username)
    if password is not None:
        flags |= 0x40
        payload += field(password)
    return pkt(0x10, field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + payload)


def subscribe_pkt(pkid, filt, qos=0):
    return pkt(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def publish_pkt(topic, payload=b"", qos=0, retain=False, pkid=None):
    kind = 0x30 | (qos << 1) | (1 if retain else 0)
    body = field(topic)
    if qos > 0:
        body += pkid.to_bytes(2, "big")
    return pkt(kind, body + payload)


def read_exact(s, n):
    buf = b""
    while len(buf) < n:
        chunk = s.recv(n - len(buf))
        if not chunk:
            raise ConnectionError("EOF")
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


def parse_publish(kind, body):
    qos = (kind >> 1) & 3
    tlen = int.from_bytes(body[:2], "big")
    topic = body[2:2 + tlen].decode()
    rest = body[2 + tlen:]
    if qos > 0:
        return {"qos": qos, "topic": topic, "pkid": int.from_bytes(rest[:2], "big"), "payload": rest[2:]}
    return {"qos": 0, "topic": topic, "pkid": None, "payload": rest}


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


def open_mqtt(port, cid, clean=True, keepalive=60, username=None, password=None, will=None,
              timeout=3.0):
    end = time.time() + timeout
    last = None
    while True:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
            break
        except OSError as e:
            last = repr(e)
            if time.time() >= end:
                raise
            time.sleep(0.05)
    s.settimeout(3.0)
    s.sendall(connect_pkt(cid, clean=clean, keepalive=keepalive, username=username,
                          password=password, will=will))
    st, k, b = read_packet_safe(s, timeout=1.5)
    if (st, k, b) != ("pkt", 0x20, b"\x00\x00") and not (k == 0x20 and b and len(b) == 2 and b[1] == 0):
        s.close()
        raise AssertionError(f"connect failed: {cid} {st} {k} {b} {last}")
    return s, b


def read_packet_safe(s, timeout=2.0):
    """Returns (status, kind, body) where status is 'pkt' | 'closed' | 'timeout'."""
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


def expect_connack_refused(s, allowed_codes=(4, 5)):
    st, k, b = read_packet_safe(s, timeout=1.5)
    assert st == "pkt" and k == 0x20 and b is not None and len(b) == 2, (st, k, b)
    assert b[0] == 0 and b[1] in allowed_codes, (allowed_codes, b)
    st2, k2, b2 = read_packet_safe(s, timeout=1.5)
    assert st2 == "closed", ("expected close after refused CONNACK", st2, k2, b2)


def subscribe(s, pkid, filt, qos=0):
    s.sendall(subscribe_pkt(pkid, filt, qos))
    st, k, b = read_packet_safe(s)
    assert st == "pkt" and k == 0x90 and b[:2] == pkid.to_bytes(2, "big"), (st, k, b)
    return list(b[2:])


def disconnect_clean(s):
    try:
        s.sendall(b"\xe0\x00")
        time.sleep(0.1)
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


def ping_ok(s, timeout=1.0):
    s.sendall(b"\xc0\x00")
    st, k, b = read_packet_safe(s, timeout=timeout)
    assert (st, k, b) == ("pkt", 0xD0, b""), (st, k, b)


# ---- credentials / ACL file helpers ----------------------------------------

def hash_password(password, salt_hex="00112233445566778899aabbccddeeff", iterations=2000):
    dk = hashlib.pbkdf2_hmac("sha256", password if isinstance(password, bytes) else password.encode(),
                             bytes.fromhex(salt_hex), iterations, 32)
    return f"$pbkdf2-sha256${iterations}${salt_hex}${dk.hex()}"


ACL_TEXT = """topic read public/#

user alice
topic read sensors/#
topic write cmd/alice/#
"""


# ---- broker process & logs --------------------------------------------------

LOG_RE = re.compile(r"^ts=(\d+) level=([a-z]+) event=([a-z_]+)(| .*)$")


def parse_fields(rest):
    fields = {}
    rest = rest.strip()
    if not rest:
        return fields
    for tok in rest.split(" "):
        if "=" in tok:
            k, v = tok.split("=", 1)
            fields[k] = v
    return fields


def parse_log_lines(text):
    events = []
    for line in text.splitlines():
        m = LOG_RE.match(line)
        if not m:
            continue
        fields = parse_fields(m.group(4))
        fields["ts"] = m.group(1)
        fields["level"] = m.group(2)
        fields["event"] = m.group(3)
        events.append(fields)
    return events


class Broker:
    def __init__(self, bin_path, env_extra=None, port=None):
        self.bin_path = bin_path
        self.env_extra = env_extra or {}
        self.port = port if port is not None else self._free_port()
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

    def start(self, expect_fail=False):
        env = dict(os.environ)
        env["PORT"] = str(self.port)
        for k, v in self.env_extra.items():
            env[k] = str(v)
        fd, self.log_path = tempfile.mkstemp(prefix="obs-tio-", suffix=".log")
        self.log_file = os.fdopen(fd, "wb")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=self.log_file, stderr=subprocess.STDOUT)
        if expect_fail:
            try:
                self.proc.wait(timeout=4.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
                raise AssertionError("broker started despite invalid observability config: " + self.tail())
            return self.proc.returncode, self.tail()
        end = time.time() + 5.0
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(f"broker exited during startup ({self.proc.returncode}): " + self.tail())
            if wait_port(self.port, timeout=0.15):
                time.sleep(0.08)
                return self
        raise RuntimeError("broker did not listen: " + self.tail())

    def log_text(self):
        try:
            with open(self.log_path, "r", errors="replace") as f:
                return f.read()
        except OSError:
            return ""

    def tail(self):
        return self.log_text()[-2000:]

    def events(self):
        return parse_log_lines(self.log_text())

    def wait_event(self, event, pred=None, timeout=3.0, count=1):
        end = time.time() + timeout
        while True:
            evs = [e for e in self.events() if e["event"] == event and (pred is None or pred(e))]
            if len(evs) >= count:
                return evs
            if time.time() >= end:
                raise AssertionError(f"timed out waiting for event={event} (got {self.events()[-8:]})")
            time.sleep(0.05)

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


# ---- metric scrape ----------------------------------------------------------

REQUIRED_METRICS = [
    "tio_uptime_seconds",
    "tio_connections_total",
    "tio_connections_connected",
    "tio_sessions_offline",
    "tio_subscriptions",
    "tio_retained_messages",
    "tio_retained_bytes",
    "tio_stored_bytes",
    "tio_messages_received_total",
    "tio_messages_sent_total",
    "tio_bytes_received_total",
    "tio_bytes_sent_total",
]


def http_get_raw(port, path="/metrics", timeout=2.0):
    s = socket.create_connection(("127.0.0.1", port), timeout=timeout)
    s.settimeout(timeout)
    try:
        s.sendall((f"GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n").encode())
        data = b""
        while True:
            chunk = s.recv(65536)
            if not chunk:
                break
            data += chunk
    finally:
        s.close()
    head, _, body = data.partition(b"\r\n\r\n")
    lines = head.decode("latin1").split("\r\n")
    status = int(lines[0].split(" ")[1]) if len(lines[0].split(" ")) > 1 else 0
    headers = {}
    for line in lines[1:]:
        if ":" in line:
            k, v = line.split(":", 1)
            headers[k.strip().lower()] = v.strip()
    return status, headers, body.decode("utf-8", "replace")


def scrape(port):
    status, headers, body = http_get_raw(port, "/metrics")
    assert status == 200, (status, body[:200])
    assert "text/plain" in headers.get("content-type", ""), headers
    metrics = {}
    for line in body.splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = line.split()
        assert len(parts) == 2, line
        name, value = parts
        metrics[name] = float(value)
    for name in REQUIRED_METRICS:
        assert name in metrics, f"missing metric {name}; got {sorted(metrics)}"
    return metrics


# ---- tests ------------------------------------------------------------------

def test_structured_logs_connect_disconnect_reasons(bin_path):
    b = Broker(bin_path, {"TIO_LOG_LEVEL": "info"}).start()
    try:
        listen = b.wait_event("listen", lambda e: e.get("addr", "").endswith(str(b.port)))
        assert listen[0]["level"] == "info"

        # clean connect + clean DISCONNECT
        a, _ = open_mqtt(b.port, b"logA", clean=True)
        ev = b.wait_event("connect", lambda e: e.get("client_id") == "logA")[0]
        assert ev["level"] == "info" and ev.get("clean") == "1" and ev.get("session_present") == "0", ev
        assert "username" in ev, ev
        disconnect_clean(a)
        b.wait_event("disconnect", lambda e: e.get("client_id") == "logA" and e.get("reason") == "clean")

        # persistent session: abrupt EOF -> eof, reconnect -> session_present=1, clean DISCONNECT
        ps, body = open_mqtt(b.port, b"logB", clean=False)
        assert body == b"\x00\x00"
        evs = b.wait_event("connect", lambda e: e.get("client_id") == "logB" and e.get("session_present") == "0")
        close_quiet(ps)  # no DISCONNECT
        b.wait_event("disconnect", lambda e: e.get("client_id") == "logB" and e.get("reason") == "eof")
        ps2, body = open_mqtt(b.port, b"logB", clean=False)
        assert body == b"\x01\x00", body
        b.wait_event("connect", lambda e: e.get("client_id") == "logB" and e.get("session_present") == "1")
        disconnect_clean(ps2)
        b.wait_event("disconnect", lambda e: e.get("client_id") == "logB" and e.get("reason") == "clean")

        # takeover: old connection reason=takeover
        c1, _ = open_mqtt(b.port, b"logC", clean=False)
        b.wait_event("connect", lambda e: e.get("client_id") == "logC")
        c2, body = open_mqtt(b.port, b"logC", clean=False)
        assert body == b"\x01\x00", body
        b.wait_event("disconnect", lambda e: e.get("client_id") == "logC" and e.get("reason") == "takeover")
        close_quiet(c1)
        disconnect_clean(c2)

        # keepalive timeout (~1.5s for keepalive=1)
        k, _ = open_mqtt(b.port, b"logD", clean=True, keepalive=1)
        b.wait_event("connect", lambda e: e.get("client_id") == "logD")
        ev = b.wait_event("disconnect", lambda e: e.get("client_id") == "logD" and e.get("reason") == "keepalive",
                          timeout=4.0)[0]
        assert ev["level"] == "info"
        close_quiet(k)

        # all structured lines have numeric ts and valid levels
        for e in b.events():
            assert e["ts"].isdigit() and e["level"] in ("debug", "info", "warn", "error"), e
    finally:
        b.stop()


def test_structured_logs_auth_acl_and_level_filtering(bin_path):
    d = tempfile.mkdtemp(prefix="tio-obs-")
    try:
        users_path = os.path.join(d, "users")
        acl_path = os.path.join(d, "acl")
        with open(users_path, "w") as f:
            f.write("# users\nalice:" + hash_password("alice-secret") + "\n")
        with open(acl_path, "w") as f:
            f.write(ACL_TEXT)

        env = {"TIO_USERS_FILE": users_path, "TIO_ACL_FILE": acl_path, "TIO_LOG_LEVEL": "info"}
        b = Broker(bin_path, env).start()
        try:
            # wrong password -> auth_fail, password never logged
            s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
            s.sendall(connect_pkt("badpw", username="alice", password="wrong-password-bytes"))
            expect_connack_refused(s)
            s.close()
            ev = b.wait_event("auth_fail", lambda e: e.get("username") == "alice")[0]
            assert ev["level"] == "warn" and ev.get("reason") == "bad_credentials", ev

            # missing credentials -> auth_fail
            s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
            s.sendall(connect_pkt("nocreds"))
            expect_connack_refused(s)
            s.close()
            evs = b.wait_event("auth_fail", count=2)
            assert evs[-1]["level"] == "warn" and "reason" in evs[-1], evs

            # valid auth -> connect with username
            a, _ = open_mqtt(b.port, b"alice1", username="alice", password="alice-secret")
            ev = b.wait_event("connect", lambda e: e.get("client_id") == "alice1")[0]
            assert ev.get("username") == "alice" and ev.get("clean") == "1", ev

            # denied subscribe -> acl_deny action=subscribe topic=#
            assert subscribe(a, 1, "#", 0) == [0x80]
            ev = b.wait_event("acl_deny", lambda e: e.get("action") == "subscribe")[0]
            assert ev["level"] == "warn" and ev.get("user") == "alice" and ev.get("topic") == "#", ev
            # allowed subscribe produces no new acl_deny
            before_deny = len([e for e in b.events() if e["event"] == "acl_deny"])
            assert subscribe(a, 2, "sensors/#", 1) == [1]
            time.sleep(0.1)
            after_deny = len([e for e in b.events() if e["event"] == "acl_deny"])
            assert after_deny == before_deny

            # denied will at CONNECT -> acl_deny action=will topic=bob/will
            s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
            s.sendall(connect_pkt("willdenied", username="alice", password="alice-secret",
                                  will=("bob/will", b"x")))
            expect_connack_refused(s, allowed_codes=(5,))
            s.close()
            ev = b.wait_event("acl_deny", lambda e: e.get("action") == "will")[0]
            assert ev.get("user") == "alice" and ev.get("topic") == "bob/will", ev

            # denied publish -> acl_deny action=publish, connection closes
            a.sendall(publish_pkt("bob/evil", b"no", qos=1, pkid=5))
            st, k, body = read_packet_safe(a, timeout=1.5)
            assert st == "closed", (st, k, body)
            close_quiet(a)
            ev = b.wait_event("acl_deny", lambda e: e.get("action") == "publish")[0]
            assert ev.get("user") == "alice" and ev.get("topic") == "bob/evil", ev
            assert ev["level"] == "warn"

            # no secret material anywhere in logs
            logs = b.log_text()
            assert "alice-secret" not in logs and "wrong-password-bytes" not in logs, logs[-1000:]
        finally:
            b.stop()

        # TIO_LOG_LEVEL=warn: connect/disconnect suppressed, auth_fail (warn) still emitted
        env_warn = dict(env)
        env_warn["TIO_LOG_LEVEL"] = "warn"
        b = Broker(bin_path, env_warn).start()
        try:
            p, _ = open_mqtt(b.port, b"warnping", username="alice", password="alice-secret")
            ping_ok(p)
            disconnect_clean(p)
            s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
            s.sendall(connect_pkt("warnbad", username="alice", password="nope"))
            expect_connack_refused(s)
            s.close()
            time.sleep(0.2)
            evs = b.events()
            assert any(e["event"] == "auth_fail" for e in evs), evs
            assert not any(e["event"] == "connect" for e in evs), evs
            assert not any(e["event"] == "disconnect" for e in evs), evs
        finally:
            b.stop()

        # TIO_LOG_LEVEL=error: warn events suppressed too
        env_err = dict(env)
        env_err["TIO_LOG_LEVEL"] = "error"
        b = Broker(bin_path, env_err).start()
        try:
            p, _ = open_mqtt(b.port, b"errping", username="alice", password="alice-secret")
            ping_ok(p)
            disconnect_clean(p)
            s = socket.create_connection(("127.0.0.1", b.port), timeout=2.0)
            s.sendall(connect_pkt("errbad", username="alice", password="nope"))
            expect_connack_refused(s)
            s.close()
            time.sleep(0.2)
            evs = b.events()
            assert not any(e["level"] in ("info", "warn") for e in evs), evs
        finally:
            b.stop()

        # invalid TIO_LOG_LEVEL fails startup loudly
        br = Broker(bin_path, {"TIO_LOG_LEVEL": "verbose"})
        code, tail = br.start(expect_fail=True)
        assert code != 0 and tail.strip(), (code, tail)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_prometheus_metrics_endpoint(bin_path):
    mport = Broker._free_port()
    b = Broker(bin_path, {"TIO_METRICS_LISTEN": f"127.0.0.1:{mport}"}).start()
    try:
        base = scrape(mport)
        assert base["tio_uptime_seconds"] >= 0
        assert base["tio_connections_total"] == 0, base
        assert base["tio_connections_connected"] == 0, base
        assert base["tio_retained_messages"] == 0 and base["tio_retained_bytes"] == 0, base

        # 1) connect two clients; metrics reflect counters and gauges
        sub, _ = open_mqtt(b.port, b"obs-sub", clean=True)
        assert subscribe(sub, 1, "m/#", 0) == [0]
        pub, _ = open_mqtt(b.port, b"obs-pub", clean=True)
        s1 = scrape(mport)
        assert s1["tio_connections_total"] == base["tio_connections_total"] + 2, (base, s1)
        assert s1["tio_connections_connected"] == base["tio_connections_connected"] + 2, s1
        assert s1["tio_subscriptions"] == base["tio_subscriptions"] + 1, s1

        # 2) publish 3 QoS0 messages delivered to sub + 1 retained publish
        for i, payload in enumerate((b"a", b"bb", b"ccc")):
            pub.sendall(publish_pkt("m/x", payload, qos=0))
        got = []
        for _ in range(3):
            st, k, body = read_packet_safe(sub, timeout=1.5)
            assert st == "pkt" and (k & 0xF0) == 0x30, (st, k, body)
            m = parse_publish(k, body)
            assert m["topic"] == "m/x", m
            got.append(m["payload"])
        assert got == [b"a", b"bb", b"ccc"], got
        pub.sendall(publish_pkt("r/1", b"hello", qos=0, retain=True))
        # Synchronize: PINGREQ/PINGRESP guarantees the broker processed the retained publish.
        ping_ok(pub)
        s2 = scrape(mport)
        assert s2["tio_messages_received_total"] == s1["tio_messages_received_total"] + 4, (s1, s2)
        assert s2["tio_messages_sent_total"] == s1["tio_messages_sent_total"] + 3, (s1, s2)
        assert s2["tio_retained_messages"] == base["tio_retained_messages"] + 1, s2
        assert s2["tio_retained_bytes"] == base["tio_retained_bytes"] + 3 + 5, s2
        assert s2["tio_stored_bytes"] > s1["tio_stored_bytes"], (s1, s2)
        assert s2["tio_bytes_received_total"] > s1["tio_bytes_received_total"], (s1, s2)
        assert s2["tio_bytes_sent_total"] > s1["tio_bytes_sent_total"], (s1, s2)
        assert s2["tio_uptime_seconds"] >= base["tio_uptime_seconds"]

        # 3) clear retained -> gauges return to base; no subscriber matched r/1
        pub.sendall(publish_pkt("r/1", b"", qos=0, retain=True))
        ping_ok(pub)
        s3 = scrape(mport)
        assert s3["tio_retained_messages"] == base["tio_retained_messages"], s3
        assert s3["tio_retained_bytes"] == base["tio_retained_bytes"], s3
        assert s3["tio_messages_received_total"] == s2["tio_messages_received_total"] + 1, (s2, s3)
        assert s3["tio_messages_sent_total"] == s2["tio_messages_sent_total"], (s2, s3)

        # 4) offline persistent session gauge + resume counter
        ps, body = open_mqtt(b.port, b"obs-ps", clean=False)
        assert body == b"\x00\x00"
        assert subscribe(ps, 1, "p/#", 1) == [1]
        disconnect_clean(ps)
        # wait until offline is observed by scraping until gauge settles
        end = time.time() + 2.0
        s4 = None
        while time.time() < end:
            s4 = scrape(mport)
            if s4["tio_sessions_offline"] == base["tio_sessions_offline"] + 1:
                break
            time.sleep(0.05)
        assert s4["tio_sessions_offline"] == base["tio_sessions_offline"] + 1, s4
        assert s4["tio_subscriptions"] == base["tio_subscriptions"] + 2, s4  # sub + ps
        assert s4["tio_connections_total"] == s1["tio_connections_total"] + 1, (s1, s4)
        ps2, body = open_mqtt(b.port, b"obs-ps", clean=False)
        assert body == b"\x01\x00", body
        ping_ok(ps2)
        s5 = scrape(mport)
        assert s5["tio_sessions_offline"] == base["tio_sessions_offline"], s5
        assert s5["tio_connections_total"] == s4["tio_connections_total"] + 1, (s4, s5)
        assert s5["tio_connections_connected"] == base["tio_connections_connected"] + 3, s5
        assert s5["tio_subscriptions"] == base["tio_subscriptions"] + 2, s5

        # 5) disconnect all: connected back to 0, clean sessions drop subscriptions, persistent stays offline
        disconnect_clean(sub)
        disconnect_clean(pub)
        disconnect_clean(ps2)
        end = time.time() + 2.0
        s6 = {}
        while time.time() < end:
            s6 = scrape(mport)
            if (s6["tio_connections_connected"] == base["tio_connections_connected"]
                    and s6["tio_sessions_offline"] == base["tio_sessions_offline"] + 1):
                break
            time.sleep(0.05)
        assert s6["tio_connections_connected"] == base["tio_connections_connected"], s6
        assert s6["tio_sessions_offline"] == base["tio_sessions_offline"] + 1, s6
        assert s6["tio_subscriptions"] == base["tio_subscriptions"] + 1, s6

        # 6) HTTP errors: 404 for other path
        status, headers, body = http_get_raw(mport, "/nope")
        assert status == 404, (status, headers, body[:100])

        # 7) non-blocking: partial/slow HTTP request must not block MQTT or other scrapes
        slow = socket.create_connection(("127.0.0.1", mport), timeout=2.0)
        slow.sendall(b"GET /met")
        t0 = time.time()
        probe, _ = open_mqtt(b.port, b"obs-probe", clean=True)
        ping_ok(probe, timeout=1.0)
        assert time.time() - t0 < 1.0, "MQTT slowed by slow metrics client"
        s_fast = scrape(mport)
        assert s_fast["tio_connections_connected"] == base["tio_connections_connected"] + 1
        disconnect_clean(probe)
        close_quiet(slow)
    finally:
        b.stop()

    # invalid metrics listen value and busy metrics port fail startup loudly
    br = Broker(bin_path, {"TIO_METRICS_LISTEN": "not-an-addr"})
    code, tail = br.start(expect_fail=True)
    assert code != 0 and tail.strip(), (code, tail)

    mport2 = Broker._free_port()
    b1 = Broker(bin_path, {"TIO_METRICS_LISTEN": f"127.0.0.1:{mport2}"}).start()
    try:
        b2 = Broker(bin_path, {"TIO_METRICS_LISTEN": f"127.0.0.1:{mport2}"})
        code, tail = b2.start(expect_fail=True)
        assert code != 0 and tail.strip(), ("busy metrics port", code, tail)
    finally:
        b1.stop()


TESTS = [
    ("structured logs connect/disconnect reasons", test_structured_logs_connect_disconnect_reasons),
    ("structured logs auth/ACL events and level filtering", test_structured_logs_auth_acl_and_level_filtering),
    ("prometheus metrics endpoint", test_prometheus_metrics_endpoint),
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
            print(f"ok: obs/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: obs/{name}: {type(e).__name__}: {e}")
    print(f"obs: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
