#!/usr/bin/env python3
"""Gatekeeper acceptance test for P4: username/password authentication and topic ACLs.

Black-box over raw MQTT 3.1.1 sockets. Starts ./tio with TIO_USERS_FILE / TIO_ACL_FILE /
TIO_ALLOW_ANONYMOUS pointing at temporary files.

Usage:
    python3 tests/auth/auth_acl_broker.py [--bin ./tio]

Contract under test:
  - TIO_USERS_FILE lines: `username:$pbkdf2-sha256$<iterations>$<salt_hex>$<hash_hex>`
    (PBKDF2-HMAC-SHA256, 32-byte hash, raw CONNECT password bytes). `#` comments and blank
    lines ignored. Duplicate user, malformed entry, missing/unreadable file => startup fails
    loudly (non-zero exit, message on stdout/stderr).
  - With TIO_USERS_FILE set, CONNECT requires valid username+password: missing flag, unknown
    user or wrong password gets CONNACK return code 0x04 or 0x05 and the connection closes.
    Failed auth never disturbs an existing connection or session with the same ClientId.
    `TIO_ALLOW_ANONYMOUS=1` lets clients without credentials connect as anonymous (subject to
    ACL); `0` (default when users file is set) refuses them; other values fail startup.
  - clean=0 sessions are owned by the authenticated username: a different authenticated user
    cannot take over the ClientId (CONNACK 0x05), the owner still gets session_present=1.
    Ownership survives restart when TIO_DATA_DIR persistence is enabled.
  - TIO_ACL_FILE lines: `user <name>` (rules before the first `user` line apply to anonymous),
    `topic [read|write|readwrite] <filter>` (default readwrite), `#` comments, blank lines.
    Malformed lines, invalid filters, missing file => startup fails loudly.
  - ACL semantics:
      publish: topic must match an allowed write filter; a denied PUBLISH is not delivered or
        retained and the broker closes that network connection (no positive ack);
      subscribe: requested filter must be fully covered by allowed read filters (every topic
        matched by the request matches an allowed read filter); otherwise SUBACK 0x80 for that
        filter (per-filter, mixed SUBSCRIBE gets mixed codes);
      will: will topic is checked as a publish at CONNECT; denied => CONNACK 0x05, closes.
  - With TIO_USERS_FILE / TIO_ACL_FILE unset or empty, that layer is disabled (broker stays
    open/anonymous as before). TIO_ALLOW_ANONYMOUS only matters when a users file is active.
  - Cover rule uses MQTT filter semantics: e.g. allowed `sensors/#` allows subscribing to the
    literal filter `sensors` (since `sensors/#` matches topic `sensors`), while allowed `bob/+`
    does not allow `bob/#` or `bob/a/b`.
"""
import argparse
import hashlib
import os
import shutil
import socket
import subprocess
import sys
import tempfile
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


def connect_pkt(cid, clean=True, keepalive=60, username=None, password=None,
                will=None, will_qos=0, will_retain=False):
    flags = 0x02 if clean else 0
    payload = field(cid)
    if will is not None:
        wtopic, wpayload = will
        flags |= 0x04 | ((will_qos & 3) << 3) | (0x20 if will_retain else 0)
        payload += field(wtopic) + field(wpayload)
    if username is not None:
        flags |= 0x80
        payload += field(username)
    if password is not None:
        if username is None:
            raise ValueError("password flag requires username flag in MQTT 3.1.1")
        flags |= 0x40
        payload += field(password)
    return pkt(0x10, field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + payload)


def subscribe_pkt(pkid, filters):
    body = pkid.to_bytes(2, "big")
    for filt, qos in filters:
        body += field(filt) + bytes([qos])
    return pkt(0x82, body)


def publish_pkt(topic, payload=b"", qos=0, retain=False, pkid=None):
    kind = 0x30 | (qos << 1) | (1 if retain else 0)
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


def parse_publish(kind, body):
    qos = (kind >> 1) & 3
    retain = bool(kind & 1)
    tlen = int.from_bytes(body[:2], "big")
    topic = body[2:2 + tlen].decode()
    rest = body[2 + tlen:]
    if qos > 0:
        return {"qos": qos, "retain": retain, "topic": topic,
                "pkid": int.from_bytes(rest[:2], "big"), "payload": rest[2:]}
    return {"qos": qos, "retain": retain, "topic": topic, "pkid": None, "payload": rest}


def expect_kind(s, kind, body=None, timeout=2.0):
    st, k, b = recv_packet(s, timeout=timeout)
    assert st == "pkt" and k == kind, (hex(kind), st, k, b)
    if body is not None:
        assert b == body, (hex(kind), b, body)
    return b


def expect_closed(s, timeout=2.0):
    st, k, b = recv_packet(s, timeout=timeout)
    assert st == "closed", f"expected closed, got {st} {k} {b}"


def expect_no_publish(s, timeout=0.35):
    st, k, b = recv_packet(s, timeout=timeout)
    assert st == "timeout", f"unexpected frame/state: {st} {k} {b}"


def ping_ok(s, timeout=2.0):
    s.sendall(b"\xc0\x00")
    expect_kind(s, 0xD0, b"", timeout=timeout)


def connect(port, cid, clean=True, username=None, password=None, will=None,
            will_qos=0, will_retain=False, timeout=2.0, dest=None):
    last = None
    end = time.time() + timeout
    while True:
        try:
            s = socket.create_connection(("127.0.0.1", port), timeout=3.0)
        except OSError as e:
            last = repr(e)
            if time.time() >= end:
                raise
            time.sleep(0.05)
            continue
        s.sendall(connect_pkt(cid, clean=clean, username=username, password=password,
                              will=will, will_qos=will_qos, will_retain=will_retain))
        st, k, b = recv_packet(s, timeout=1.5)
        last = (st, k, b)
        if st == "pkt" and k == 0x20 and b is not None and len(b) == 2:
            if dest is not None:
                dest.append((s, b))
            return s, b
        if st == "pkt" and k == 0x20 and b is not None and len(b) != 2:
            # MQTT 5 CONNACK would be a protocol bug for a 3.1.1 broker.
            raise AssertionError(f"expected 2-byte CONNACK, got {b.hex()}")
        s.close()
        if st in ("closed", "timeout") and b is None:
            # Broker closed without CONNACK: for failure cases the caller inspects raw bytes.
            raise ConnectionError(f"closed before CONNACK: {st} {k} {b}")
        if time.time() >= end:
            raise AssertionError((cid, last))
        time.sleep(0.05)


def raw_connect(port, cid, **kw):
    s = socket.create_connection(("127.0.0.1", port), timeout=3.0)
    s.sendall(connect_pkt(cid, **kw))
    return s


def expect_connect_refused(port, cid, allowed_codes=(4, 5), **kw):
    s = raw_connect(port, cid, **kw)
    try:
        st, k, b = recv_packet(s, timeout=1.5)
        assert st == "pkt" and k == 0x20 and b is not None and len(b) == 2, (st, k, b)
        assert b[0] == 0, f"failure CONNACK must have session_present=0, got {b.hex()}"
        assert b[1] in allowed_codes, f"expected CONNACK code in {allowed_codes}, got {b[1]}"
        # Broker must close the connection after refusing.
        expect_closed(s, timeout=1.5)
    finally:
        s.close()


def subscribe_codes(s, pkid, filters):
    s.sendall(subscribe_pkt(pkid, filters))
    body = expect_kind(s, 0x90)
    assert body[:2] == pkid.to_bytes(2, "big"), body
    return list(body[2:])


def expect_publish(s, timeout=2.0):
    st, k, b = recv_packet(s, timeout=timeout)
    assert st == "pkt", f"expected PUBLISH, got {st} {k} {b}"
    return parse_publish(k, b)


def ack_publish(s, p):
    if p["qos"] == 1:
        s.sendall(pkt(0x40, p["pkid"].to_bytes(2, "big")))
    elif p["qos"] == 2:
        s.sendall(pkt(0x50, p["pkid"].to_bytes(2, "big")))
        expect_kind(s, 0x62, p["pkid"].to_bytes(2, "big"))
        s.sendall(pkt(0x70, p["pkid"].to_bytes(2, "big")))


def publish_qos1_acked(s, topic, payload, pkid, retain=False):
    s.sendall(publish_pkt(topic, payload, qos=1, retain=retain, pkid=pkid))
    expect_kind(s, 0x40, pkid.to_bytes(2, "big"))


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
        s.close()
    except OSError:
        pass


# ---- credential / ACL file helpers -----------------------------------------

def hash_password(password, salt_hex="00112233445566778899aabbccddeeff", iterations=2000):
    dk = hashlib.pbkdf2_hmac("sha256", password if isinstance(password, bytes) else password.encode(),
                             bytes.fromhex(salt_hex), iterations, 32)
    return f"$pbkdf2-sha256${iterations}${salt_hex}${dk.hex()}"


def write_users(path, users):
    lines = ["# tio users"]
    for name, password in users.items():
        lines.append(f"{name}:{hash_password(password)}")
    with open(path, "w") as f:
        f.write("\n".join(lines) + "\n")


def write_text(path, text):
    with open(path, "w") as f:
        f.write(text)


ACL_TEXT = """# rules before any user apply to anonymous clients
topic read public/#
topic write public/#

user alice
topic readwrite sensors/#
topic read cmd/alice/#
topic write cmd/alice/#
topic readwrite share/#

user bob
topic read bob/+
topic write bob/#
topic read share/#
"""


# ---- broker process ---------------------------------------------------------

class Broker:
    def __init__(self, bin_path, env_extra=None):
        self.bin_path = bin_path
        self.env_extra = env_extra or {}
        self.proc = None
        self.port = None
        self.log_path = None
        self.log_file = None

    def start(self, expect_fail=False):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        self.port = s.getsockname()[1]
        s.close()
        env = dict(os.environ)
        env["PORT"] = str(self.port)
        for k, v in self.env_extra.items():
            env[k] = str(v)
        fd, self.log_path = tempfile.mkstemp(prefix="auth-tio-", suffix=".log")
        self.log_file = os.fdopen(fd, "wb")
        self.proc = subprocess.Popen([os.path.abspath(self.bin_path)], env=env,
                                     stdout=self.log_file, stderr=subprocess.STDOUT)
        if expect_fail:
            try:
                self.proc.wait(timeout=4.0)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
                raise AssertionError("broker started despite invalid auth/ACL config: " + self.tail())
            return self.proc.returncode, self.tail()
        end = time.time() + 5.0
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(f"broker exited during startup (code {self.proc.returncode}): " + self.tail())
            try:
                c = socket.create_connection(("127.0.0.1", self.port), timeout=0.2)
                c.close()
                time.sleep(0.1)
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


def with_env(files, fn):
    d = tempfile.mkdtemp(prefix="tio-auth-")
    try:
        users_path = os.path.join(d, "users")
        acl_path = os.path.join(d, "acl")
        write_users(users_path, {"alice": "alice-secret", "bob": "bob-secret",
                                 "carol": b"bin\xff\x00pw"})
        write_text(acl_path, ACL_TEXT)
        env = {"TIO_USERS_FILE": users_path, "TIO_ACL_FILE": acl_path}
        env.update(files(d, users_path, acl_path))
        fn(env, d, users_path, acl_path)
    finally:
        shutil.rmtree(d, ignore_errors=True)


# ---- tests ------------------------------------------------------------------

def test_auth_required_for_bad_or_missing_credentials(bin_path):
    bin_path = bin_path

    def run(env, d, users_path, acl_path):
        b = Broker(bin_path, env).start()
        try:
            # valid credentials
            s, body = connect(b.port, b"ok", username="alice", password="alice-secret")
            assert body == b"\x00\x00", body
            ping_ok(s)
            disconnect_clean(s)
            # missing credentials
            expect_connect_refused(b.port, b"nocreds")
            # missing password
            expect_connect_refused(b.port, b"nopass", username="alice")
            # wrong password / case sensitive
            expect_connect_refused(b.port, b"wrong", username="alice", password="wrong")
            expect_connect_refused(b.port, b"wrongcase", username="alice", password="ALICE-SECRET")
            # unknown user
            expect_connect_refused(b.port, b"unknown", username="mallory", password="alice-secret")
            # password is raw binary (non-UTF-8 and embedded NUL); compared byte-exactly.
            # (PBKDF2/HMAC cannot distinguish trailing-zero padding; not asserted here.)
            expect_connect_refused(b.port, b"binpw", username="alice",
                                   password=b"alice-secret\x00x")
            s, body = connect(b.port, b"binok", username="carol", password=b"bin\xff\x00pw")
            assert body == b"\x00\x00", body
            ping_ok(s)
            disconnect_clean(s)
            expect_connect_refused(b.port, b"binbad1", username="carol", password=b"bin\xff\x00px")
            expect_connect_refused(b.port, b"binbad2", username="carol", password=b"bin\x00pw")
            # server still healthy
            s, _ = connect(b.port, b"ok2", username="bob", password="bob-secret")
            ping_ok(s)
            disconnect_clean(s)
        finally:
            b.stop()
    with_env(lambda d, u, a: {}, run)


def test_failed_auth_does_not_disturb_existing_connection_or_session(bin_path):
    def run(env, d, users_path, acl_path):
        b = Broker(bin_path, env).start()
        try:
            victim, body = connect(b.port, b"victim", clean=False, username="alice", password="alice-secret")
            assert body == b"\x00\x00"
            codes = subscribe_codes(victim, 1, [("sensors/#", 1)])
            assert codes == [1], codes
            # Failed auth with the same client id must not kick the live connection.
            expect_connect_refused(b.port, b"victim", username="alice", password="nope")
            expect_connect_refused(b.port, b"victim", username="bob", password="bob-secret",
                                   allowed_codes=(5,))
            ping_ok(victim)
            sub, _ = connect(b.port, b"chk", username="bob", password="bob-secret")
            assert subscribe_codes(sub, 1, [("sensors/#", 1)]) == [0x80]
            close_quiet(sub)
            disconnect_clean(victim)

            # Session still owned by alice; bob cannot hijack it; alice gets session_present=1.
            expect_connect_refused(b.port, b"victim", clean=False, username="bob",
                                   password="bob-secret", allowed_codes=(5,))
            again, body = connect(b.port, b"victim", clean=False, username="alice", password="alice-secret")
            assert body == b"\x01\x00", body
            pub, _ = connect(b.port, b"pub", username="alice", password="alice-secret")
            publish_qos1_acked(pub, "sensors/t", b"v", 1)
            m = expect_publish(again)
            assert m["payload"] == b"v" and m["qos"] == 1, m
            ack_publish(again, m)
            close_quiet(pub)
            disconnect_clean(again)
        finally:
            b.stop()
    with_env(lambda d, u, a: {}, run)


def test_anonymous_switch_and_bad_env(bin_path):
    def run(env, d, users_path, acl_path):
        # Default with users file: anonymous refused (covered above too).
        b = Broker(bin_path, env).start()
        try:
            expect_connect_refused(b.port, b"anon")
        finally:
            b.stop()

        env2 = dict(env)
        env2["TIO_ALLOW_ANONYMOUS"] = "1"
        b = Broker(bin_path, env2).start()
        try:
            # Anonymous connects, and only the pre-user rules apply: public/# read+write.
            a, body = connect(b.port, b"anon1")
            assert body == b"\x00\x00"
            assert subscribe_codes(a, 1, [("public/#", 0), ("share/#", 0), ("sensors/#", 0)]) == [0, 0x80, 0x80]
            a.sendall(publish_pkt("public/hello", b"hi", qos=0))
            m = expect_publish(a)
            assert m["topic"] == "public/hello" and m["payload"] == b"hi", m
            # Anonymous publish outside public/# closes the connection.
            a.sendall(publish_pkt("share/evil", b"no", qos=0))
            expect_closed(a)
            # Authenticated user still works.
            s, _ = connect(b.port, b"alice1", username="alice", password="alice-secret")
            ping_ok(s)
            disconnect_clean(s)
        finally:
            b.stop()

        env3 = dict(env)
        env3["TIO_ALLOW_ANONYMOUS"] = "maybe"
        code, tail = Broker(bin_path, env3).start(expect_fail=True)
        assert code != 0 and tail.strip(), (code, tail)

        # Without users/acl files the broker stays fully open.
        env4 = {"TIO_USERS_FILE": "", "TIO_ACL_FILE": ""}
        b = Broker(bin_path, env4).start()
        try:
            o, body = connect(b.port, b"open1")
            assert body == b"\x00\x00"
            assert subscribe_codes(o, 1, [("#", 0)]) == [0]
            disconnect_clean(o)
        finally:
            b.stop()
    with_env(lambda d, u, a: {}, run)


def test_acl_subscribe_cover_matrix_and_mixed_suback(bin_path):
    def run(env, d, users_path, acl_path):
        b = Broker(bin_path, env).start()
        try:
            s, _ = connect(b.port, b"alice-sub", username="alice", password="alice-secret")
            cases = [
                ("sensors/#", 1),
                ("sensors/+", 1),
                ("sensors/room/temp", 1),
                ("sensors/+/temp", 1),
                ("sensors/room/#", 1),
                ("sensors/+/+", 1),
                ("sensors", 1),
                ("#", 0x80),
                ("+/x", 0x80),
                ("share/#", 1),
                ("share/x", 1),
                ("cmd/alice/#", 1),
                ("cmd/bob/x", 0x80),
                ("bob/#", 0x80),
                ("public/#", 0x80),
            ]
            pkid = 1
            for filt, want in cases:
                codes = subscribe_codes(s, pkid, [(filt, 1)])
                assert codes == [want], (filt, codes, want)
                pkid += 1
            # Mixed filters in one SUBSCRIBE: per-filter result.
            codes = subscribe_codes(s, 100, [("sensors/#", 1), ("#", 1), ("cmd/alice/x", 2), ("share/#", 0)])
            assert codes == [1, 0x80, 2, 0], codes
            disconnect_clean(s)

            # bob: allowed bob/+ only covers bob/+ and literals one level under bob/.
            s, _ = connect(b.port, b"bob-sub", username="bob", password="bob-secret")
            cases = [
                ("bob/+", 1),
                ("bob/temp", 1),
                ("bob/#", 0x80),
                ("bob/a/b", 0x80),
                ("bob/+/+", 0x80),
                ("alice/x", 0x80),
                ("+/+", 0x80),
                ("+", 0x80),
                ("share/+", 1),
                ("share/#", 1),
                ("share/a/b", 1),
                ("public/x", 0x80),
            ]
            pkid = 1
            for filt, want in cases:
                codes = subscribe_codes(s, pkid, [(filt, 1)])
                assert codes == [want], ("bob", filt, codes, want)
                pkid += 1
            disconnect_clean(s)
        finally:
            b.stop()
    with_env(lambda d, u, a: {}, run)


def test_acl_publish_delivery_denied_closes_and_isolation(bin_path):
    def run(env, d, users_path, acl_path):
        b = Broker(bin_path, env).start()
        try:
            alice_sub, _ = connect(b.port, b"alice-sub", username="alice", password="alice-secret")
            assert subscribe_codes(alice_sub, 1, [("share/#", 1), ("cmd/alice/#", 1)]) == [1, 1]
            bob_sub, _ = connect(b.port, b"bob-sub", username="bob", password="bob-secret")
            assert subscribe_codes(bob_sub, 1, [("share/#", 1), ("bob/+", 1)]) == [1, 1]

            # Allowed publishes from alice and bob reach the right subscribers.
            a, _ = connect(b.port, b"alice-pub", username="alice", password="alice-secret")
            publish_qos1_acked(a, "share/x", b"from-alice", 1)
            for s in (alice_sub, bob_sub):
                m = expect_publish(s)
                assert m["topic"] == "share/x" and m["payload"] == b"from-alice" and m["qos"] == 1, m
                ack_publish(s, m)
            bpub, _ = connect(b.port, b"bob-pub", username="bob", password="bob-secret")
            publish_qos1_acked(bpub, "bob/only", b"from-bob", 1)
            m = expect_publish(bob_sub)
            assert m["payload"] == b"from-bob", m
            ack_publish(bob_sub, m)
            expect_no_publish(alice_sub)

            # Denied QoS1 publish from alice to bob/# closes alice's connection, no ack, no delivery.
            a.sendall(publish_pkt("bob/evil", b"x", qos=1, pkid=2))
            expect_closed(a, timeout=1.5)
            expect_no_publish(bob_sub)

            # Denied QoS0 publish also closes.
            a2, _ = connect(b.port, b"alice-pub2", username="alice", password="alice-secret")
            a2.sendall(publish_pkt("bob/evil2", b"y", qos=0))
            expect_closed(a2, timeout=1.5)

            # Alice explicitly subscribed to cmd/alice/# received nothing from denied publish.
            expect_no_publish(alice_sub)

            # Bob's denied publish to sensors/ closes too and is not delivered to alice.
            bpub2, _ = connect(b.port, b"bob-pub2", username="bob", password="bob-secret")
            bpub2.sendall(publish_pkt("sensors/t", b"no", qos=2, pkid=3))
            expect_closed(bpub2, timeout=1.5)

            # Alice's allowed sensors publish reaches a fresh alice subscriber.
            a3, _ = connect(b.port, b"alice-pub3", username="alice", password="alice-secret")
            asub2, _ = connect(b.port, b"alice-sub2", username="alice", password="alice-secret")
            assert subscribe_codes(asub2, 1, [("sensors/#", 1)]) == [1]
            publish_qos1_acked(a3, "sensors/room/temp", b"22", 4)
            m = expect_publish(asub2)
            assert m["topic"] == "sensors/room/temp" and m["payload"] == b"22", m
            ack_publish(asub2, m)

            for s in (alice_sub, bob_sub, a3, asub2):
                disconnect_clean(s)
        finally:
            b.stop()
    with_env(lambda d, u, a: {}, run)


def test_acl_will_and_retained(bin_path):
    def run(env, d, users_path, acl_path):
        b = Broker(bin_path, env).start()
        try:
            # Will on a denied topic is refused at CONNECT with 0x05.
            expect_connect_refused(b.port, b"badwill", username="alice", password="alice-secret",
                                   will=("bob/last", b"bye"), allowed_codes=(5,))

            # Will on an allowed topic is published on abnormal disconnect.
            ws, _ = connect(b.port, b"will-sub", username="alice", password="alice-secret")
            assert subscribe_codes(ws, 1, [("cmd/alice/#", 1)]) == [1]
            wc, _ = connect(b.port, b"will-client", username="alice", password="alice-secret",
                            will=("cmd/alice/will", b"gone"), will_qos=1)
            close_quiet(wc)  # abrupt close, no DISCONNECT
            m = expect_publish(ws, timeout=2.0)
            assert m["topic"] == "cmd/alice/will" and m["payload"] == b"gone" and m["qos"] == 1, m
            ack_publish(ws, m)
            disconnect_clean(ws)

            # Retained publish allowed for alice, read by bob (share/# read).
            a, _ = connect(b.port, b"alice-pub", username="alice", password="alice-secret")
            publish_qos1_acked(a, "share/rt", b"keep", 1, retain=True)
            disconnect_clean(a)
            bs, _ = connect(b.port, b"bob-ret", username="bob", password="bob-secret")
            assert subscribe_codes(bs, 1, [("share/#", 1)]) == [1]
            m = expect_publish(bs)
            assert m["topic"] == "share/rt" and m["payload"] == b"keep" and m["retain"] is True, m
            ack_publish(bs, m)

            # Bob has no write on share/#: clearing retained is refused (connection closes),
            # and the retained message is still there for a new subscriber.
            bs.sendall(publish_pkt("share/rt", b"", qos=1, retain=True, pkid=5))
            expect_closed(bs, timeout=1.5)
            asub, _ = connect(b.port, b"alice-ret", username="alice", password="alice-secret")
            assert subscribe_codes(asub, 1, [("share/rt", 0)]) == [0]
            m = expect_publish(asub)
            assert m["payload"] == b"keep" and m["retain"] is True, m
            disconnect_clean(asub)
        finally:
            b.stop()
    with_env(lambda d, u, a: {}, run)


def test_invalid_users_and_acl_files_fail_startup(bin_path):
    def run(env, d, users_path, acl_path):
        bad_user_files = {
            "bad_scheme": "alice:$md5$1$00$00\n",
            "bad_iterations": "alice:$pbkdf2-sha256$abc$0011$" + "00" * 32 + "\n",
            "zero_iterations": "alice:$pbkdf2-sha256$0$0011$" + "00" * 32 + "\n",
            "short_hash": "alice:$pbkdf2-sha256$2000$0011$0011\n",
            "bad_hex": "alice:$pbkdf2-sha256$2000$zz$" + "00" * 32 + "\n",
            "no_colon": "alice $pbkdf2-sha256$2000$0011$" + "00" * 32 + "\n",
            "duplicate": "alice:$pbkdf2-sha256$2000$0011$" + "00" * 32 + "\n" +
                         "alice:$pbkdf2-sha256$2000$0011$" + "11" * 32 + "\n",
            "empty_user": ":$pbkdf2-sha256$2000$0011$" + "00" * 32 + "\n",
        }
        for name, text in bad_user_files.items():
            p = os.path.join(d, "bad-users-" + name)
            write_text(p, text)
            e = dict(env)
            e["TIO_USERS_FILE"] = p
            code, tail = Broker(bin_path, e).start(expect_fail=True)
            assert code != 0 and tail.strip(), (name, code, tail)

        e = dict(env)
        e["TIO_USERS_FILE"] = os.path.join(d, "does-not-exist")
        code, tail = Broker(bin_path, e).start(expect_fail=True)
        assert code != 0 and tail.strip(), ("missing users", code, tail)

        bad_acls = {
            "unknown_directive": "user alice\nallow read sensors/#\n",
            "bad_action": "user alice\ntopic bogus sensors/#\n",
            "missing_filter": "user alice\ntopic read\n",
            "bad_filter_hash": "user alice\ntopic read a/#/b\n",
            "bad_filter_plus": "user alice\ntopic read a/b+\n",
            "empty_user": "user \ntopic read a/#\n",
            "extra_words": "user alice\ntopic read a/# extra\n",
        }
        for name, text in bad_acls.items():
            p = os.path.join(d, "bad-acl-" + name)
            write_text(p, text)
            e = dict(env)
            e["TIO_ACL_FILE"] = p
            code, tail = Broker(bin_path, e).start(expect_fail=True)
            assert code != 0 and tail.strip(), (name, code, tail)

        e = dict(env)
        e["TIO_ACL_FILE"] = os.path.join(d, "acl-missing")
        code, tail = Broker(bin_path, e).start(expect_fail=True)
        assert code != 0 and tail.strip(), ("missing acl", code, tail)
    with_env(lambda d, u, a: {}, run)


def test_session_ownership_survives_persistence_restart(bin_path):
    env = {"TIO_SESSION_EXPIRY_MS": 60000}

    def run(env_files, d, users_path, acl_path):
        data_dir = os.path.join(d, "data")
        e = dict(env_files)
        e["TIO_DATA_DIR"] = data_dir
        e.update(env)
        b = Broker(bin_path, e).start()
        try:
            s, body = connect(b.port, b"owned", clean=False, username="alice", password="alice-secret")
            assert body == b"\x00\x00"
            assert subscribe_codes(s, 1, [("sensors/#", 1)]) == [1]
            disconnect_clean(s)
        finally:
            b.stop()

        b = Broker(bin_path, e).start()
        try:
            # bob cannot take the persisted clean=0 session.
            expect_connect_refused(b.port, b"owned", clean=False, username="bob",
                                   password="bob-secret", allowed_codes=(5,))
            s, body = connect(b.port, b"owned", clean=False, username="alice", password="alice-secret")
            assert body == b"\x01\x00", body
            pub, _ = connect(b.port, b"pub", username="alice", password="alice-secret")
            publish_qos1_acked(pub, "sensors/z", b"after", 1)
            m = expect_publish(s)
            assert m["payload"] == b"after", m
            ack_publish(s, m)
            # Ownership still enforced after recovery.
            expect_connect_refused(b.port, b"owned", clean=False, username="bob",
                                   password="bob-secret", allowed_codes=(5,))
            # A clean=1 connection with the same client id from bob is also refused (takes over
            # the session, so it needs ownership).
            expect_connect_refused(b.port, b"owned", clean=True, username="bob",
                                   password="bob-secret", allowed_codes=(5,))
            # The owner's live connection and subscription were not disturbed by refused hijacks.
            publish_qos1_acked(pub, "sensors/z2", b"still-mine", 2)
            m2 = expect_publish(s)
            assert m2["payload"] == b"still-mine" and m2["qos"] == 1, m2
            ack_publish(s, m2)
            close_quiet(pub)
            disconnect_clean(s)
        finally:
            b.stop()
    with_env(lambda d, u, a: env, run)


TESTS = [
    ("auth required for bad or missing credentials", test_auth_required_for_bad_or_missing_credentials),
    ("failed auth leaves existing connection and session alone", test_failed_auth_does_not_disturb_existing_connection_or_session),
    ("anonymous switch, open default and invalid env", test_anonymous_switch_and_bad_env),
    ("ACL subscribe cover matrix and mixed SUBACK", test_acl_subscribe_cover_matrix_and_mixed_suback),
    ("ACL publish delivery, denied closes, user isolation", test_acl_publish_delivery_denied_closes_and_isolation),
    ("ACL will and retained", test_acl_will_and_retained),
    ("invalid users/ACL files fail startup", test_invalid_users_and_acl_files_fail_startup),
    ("session ownership survives persistence restart", test_session_ownership_survives_persistence_restart),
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
            print(f"ok: auth/{name}")
        except Exception as e:
            failed += 1
            print(f"FAIL: auth/{name}: {type(e).__name__}: {e}")
    print(f"auth: {len(TESTS)} checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
