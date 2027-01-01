"""Raw MQTT 3.1.1 wire helpers, strict/loose decoders, test registry and client."""
import os
import socket
import subprocess
import sys
import tempfile
import time


class CheckError(AssertionError):
    def __init__(self, message, expected=None, actual=None):
        super().__init__(message)
        self.message = message
        self.expected = expected
        self.actual = actual


class SkipTest(Exception):
    pass


def hexs(value):
    if isinstance(value, (bytes, bytearray)):
        return value.hex()
    if isinstance(value, int):
        return f"{value:02x}"
    return str(value)


def check(cond, message, expected=None, actual=None):
    if not cond:
        raise CheckError(message, expected=expected, actual=actual)


def check_eq(actual, expected, message):
    if actual != expected:
        raise CheckError(message, expected=hexs(expected), actual=hexs(actual))


# ---- test registry ---------------------------------------------------------

class TestCase:
    def __init__(self, func, covers, module):
        self.func = func
        self.name = func.__name__
        self.covers = list(covers)
        self.module = module


def test(func):
    mod = func.__module__
    if mod in ("__main__", "peer"):
        mod = "unknown"
    func._conformance_test = True
    if not hasattr(func, "_conformance_covers"):
        func._conformance_covers = []
    func._conformance_module = mod
    return func


def covers(*ids):
    def deco(func):
        func._conformance_test = True
        existing = list(getattr(func, "_conformance_covers", []))
        for i in ids:
            if i not in existing:
                existing.append(i)
        func._conformance_covers = existing
        return func
    return deco


def collect_tests(modules):
    """Import modules and return ordered list of TestCase."""
    import importlib
    cases = []
    seen = set()
    for m in modules:
        mod = importlib.import_module(m)
        for name, obj in vars(mod).items():
            if getattr(obj, "_conformance_test", False) and callable(obj):
                if name in seen:
                    raise RuntimeError(f"duplicate test name: {name}")
                seen.add(name)
                cases.append(TestCase(obj, getattr(obj, "_conformance_covers", []), m))
    return cases


# ---- wire encoding ---------------------------------------------------------

def enc_rem(n):
    out = bytearray()
    while True:
        b = n % 128
        n //= 128
        if n:
            out.append(b | 0x80)
        else:
            out.append(b)
            return bytes(out)


def packet(first, body=b""):
    return bytes([first]) + enc_rem(len(body)) + body


def field(data):
    if not isinstance(data, (bytes, bytearray)):
        data = data.encode("utf-8")
    return len(data).to_bytes(2, "big") + bytes(data)


def connect_flags(clean=True, will=False, will_qos=0, will_retain=False,
                  username=False, password=False, reserved=0):
    f = 0
    if clean:
        f |= 0x02
    if will:
        f |= 0x04
        f |= (will_qos & 0x03) << 3
        if will_retain:
            f |= 0x20
    if password:
        f |= 0x40
    if username:
        f |= 0x80
    return f | reserved


def connect_payload(client_id=b"", will_topic=None, will_msg=None,
                    username=None, password=None, extra=b""):
    if isinstance(client_id, str):
        client_id = client_id.encode("utf-8")
    p = field(client_id)
    if will_topic is not None:
        p += field(will_topic)
    if will_msg is not None:
        p += field(will_msg)
    if username is not None:
        p += field(username)
    if password is not None:
        p += field(password)
    return p + extra


def connect_raw(flags, payload, protocol_name=b"MQTT", level=4, keepalive=60, first=0x10):
    body = field(protocol_name) + bytes([level, flags]) + keepalive.to_bytes(2, "big") + payload
    return packet(first, body)


def connect_packet(client_id=b"", clean=True, keepalive=60, will_topic=None,
                   will_msg=None, will_qos=0, will_retain=False,
                   username=None, password=None, extra=b"", reserved=0):
    has_will = will_topic is not None
    flags = connect_flags(clean=clean, will=has_will, will_qos=will_qos,
                          will_retain=will_retain, username=username is not None,
                          password=password is not None, reserved=reserved)
    payload = connect_payload(client_id, will_topic, will_msg, username, password, extra)
    return connect_raw(flags, payload, keepalive=keepalive)


def publish_packet(topic, payload=b"", qos=0, retain=False, dup=False, pid=None, first=None):
    if isinstance(topic, str):
        topic = topic.encode("utf-8")
    if first is None:
        first = 0x30 | (0x08 if dup else 0) | ((qos & 3) << 1) | (1 if retain else 0)
    body = field(topic)
    if qos > 0 or pid is not None:
        if pid is None:
            pid = 1
        body += pid.to_bytes(2, "big")
    return packet(first, body + payload)


def publish_raw_topic_prefix(topic_field_bytes, rest=b"", qos=0, retain=False, dup=False, first=None):
    if first is None:
        first = 0x30 | (0x08 if dup else 0) | ((qos & 3) << 1) | (1 if retain else 0)
    return packet(first, topic_field_bytes + rest)


def subscribe_raw(pid, payload, first=0x82):
    return packet(first, pid.to_bytes(2, "big") + payload)


def subscribe_packet(pid, filters, first=0x82):
    if isinstance(filters, tuple):
        filters = [filters]
    body = pid.to_bytes(2, "big")
    for filt, qos in filters:
        if isinstance(filt, str):
            filt = filt.encode("utf-8")
        body += field(filt) + bytes([qos])
    return packet(first, body)


def unsubscribe_raw(pid, payload, first=0xA2):
    return packet(first, pid.to_bytes(2, "big") + payload)


def unsubscribe_packet(pid, filters, first=0xA2):
    if isinstance(filters, (str, bytes)):
        filters = [filters]
    body = pid.to_bytes(2, "big")
    for filt in filters:
        if isinstance(filt, str):
            filt = filt.encode("utf-8")
        body += field(filt)
    return packet(first, body)


def puback(pid):
    return packet(0x40, pid.to_bytes(2, "big"))


def pubrec(pid):
    return packet(0x50, pid.to_bytes(2, "big"))


def pubrel(pid):
    return packet(0x62, pid.to_bytes(2, "big"))


def pubcomp(pid):
    return packet(0x70, pid.to_bytes(2, "big"))


def pingreq():
    return b"\xc0\x00"


def do_publish(client, topic, payload=b"", qos=0, pid=1, retain=False):
    """Send PUBLISH and complete the inbound broker acknowledgement handshake."""
    client.send(publish_packet(topic, payload, qos=qos, pid=pid if qos else None,
                               retain=retain))
    if qos == 1:
        client.expect_packet(first=0x40, body=(pid).to_bytes(2, "big"))
    elif qos == 2:
        client.expect_packet(first=0x50, body=(pid).to_bytes(2, "big"))
        client.send(pubrel(pid))
        client.expect_packet(first=0x70, body=(pid).to_bytes(2, "big"))


def disconnect():
    return b"\xe0\x00"


# ---- decoding --------------------------------------------------------------

class Packet:
    __slots__ = ("first", "body", "raw")

    def __init__(self, first, body, raw):
        self.first = first
        self.body = body
        self.raw = raw

    @property
    def ptype(self):
        return self.first >> 4

    @property
    def flags(self):
        return self.first & 0x0F

    def __repr__(self):
        return f"Packet(first=0x{self.first:02x}, body={self.body.hex()})"


def parse_remaining(data, pos=1):
    """Decode remaining length from byte offset; returns (value, prefix_len) or raises ValueError."""
    value = 0
    mult = 1
    for i in range(4):
        if pos + i >= len(data):
            raise ValueError("truncated remaining length")
        b = data[pos + i]
        value += (b & 0x7F) * mult
        if not (b & 0x80):
            return value, pos + i + 1
        mult *= 128
    raise ValueError("malformed remaining length")


def decode_packet(raw):
    if len(raw) < 2:
        raise ValueError("truncated packet")
    rem, header_len = parse_remaining(raw)
    if len(raw) != header_len + rem:
        raise ValueError(f"length mismatch: rem={rem} total={len(raw)}")
    return Packet(raw[0], raw[header_len:], raw)


def clear_retained(client, topics):
    """Delete retained messages on the given topics and wait until processed."""
    for t in topics:
        client.send(publish_packet(t, b"", qos=0, retain=True))
    client.send(pingreq())
    client.expect_packet(first=0xD0, body=b"")


def parse_connack(pkt):
    check_eq(pkt.first, 0x20, "CONNACK fixed header")
    check_eq(len(pkt.body), 2, "CONNACK remaining length must be 2")
    return pkt.body[0], pkt.body[1]


def parse_suback(pkt):
    check_eq(pkt.first, 0x90, "SUBACK fixed header")
    if len(pkt.body) < 3:
        raise CheckError("SUBACK too short", expected="len>=3", actual=pkt.raw.hex())
    pid = int.from_bytes(pkt.body[:2], "big")
    return pid, list(pkt.body[2:])


def parse_unsuback(pkt):
    check_eq(pkt.first, 0xB0, "UNSUBACK fixed header")
    if len(pkt.body) != 2:
        raise CheckError("UNSUBACK length must be 2", expected="len=2", actual=pkt.raw.hex())
    return int.from_bytes(pkt.body, "big")


def parse_publish(pkt):
    if (pkt.first >> 4) != 3:
        raise CheckError("not a PUBLISH packet", expected="type 3", actual=pkt.raw.hex())
    body = pkt.body
    if len(body) < 2:
        raise CheckError("PUBLISH missing topic length", expected="topic length",
                         actual=pkt.raw.hex())
    tlen = int.from_bytes(body[:2], "big")
    if 2 + tlen > len(body):
        raise CheckError("PUBLISH topic truncated", expected=f"len>={2+tlen}",
                         actual=pkt.raw.hex())
    topic = body[2:2 + tlen]
    rest = body[2 + tlen:]
    qos = (pkt.first >> 1) & 3
    if qos > 0:
        if len(rest) < 2:
            raise CheckError("PUBLISH QoS>0 missing packet id", expected="pid",
                             actual=pkt.raw.hex())
        pid = int.from_bytes(rest[:2], "big")
        payload = rest[2:]
    else:
        pid = None
        payload = rest
    return {
        "topic": topic,
        "payload": payload,
        "qos": qos,
        "dup": bool(pkt.first & 0x08),
        "retain": bool(pkt.first & 0x01),
        "pid": pid,
        "first": pkt.first,
        "raw": pkt.raw,
    }


class ConnClosed(Exception):
    def __init__(self, partial=b""):
        super().__init__("connection closed")
        self.partial = partial


# ---- client ----------------------------------------------------------------

class Client:
    def __init__(self, sock, name="client"):
        self.sock = sock
        self.name = name
        self.sock.settimeout(2.0)
        self.closed = False
        self.tx = []
        self.rx = []
        self._closed_observed = False

    def fileno(self):
        return self.sock.fileno()

    def send(self, data):
        self.tx.append(bytes(data))
        try:
            self.sock.sendall(data)
        except OSError as exc:
            raise CheckError(f"{self.name}: send failed: {exc}")

    def send_raw_noblock(self, data):
        try:
            self.sock.sendall(data)
            self.tx.append(bytes(data))
        except OSError:
            pass

    def _read_exact(self, n, timeout):
        self.sock.settimeout(timeout)
        buf = bytearray()
        while len(buf) < n:
            try:
                chunk = self.sock.recv(n - len(buf))
            except socket.timeout:
                raise TimeoutError(bytes(buf))
            except (ConnectionResetError, BrokenPipeError, OSError):
                self.closed = True
                raise ConnClosed(bytes(buf))
            if not chunk:
                self.closed = True
                raise ConnClosed(bytes(buf))
            buf += chunk
        return bytes(buf)

    def try_recv(self, timeout=1.0):
        """Return Packet, None on timeout; raises ConnClosed on EOF."""
        try:
            first = self._read_exact(1, timeout)
        except TimeoutError:
            return None
        raw = bytearray(first)
        # remaining length strict decode (max 4 bytes)
        rem = 0
        mult = 1
        for i in range(4):
            try:
                b = self._read_exact(1, timeout)
            except TimeoutError as exc:
                raise CheckError("timeout mid fixed header",
                                 expected="complete packet",
                                 actual=(bytes(raw) + exc.args[0]).hex())
            raw += b
            v = b[0]
            rem += (v & 0x7F) * mult
            if not (v & 0x80):
                break
            mult *= 128
        else:
            raise CheckError("server sent malformed Remaining Length",
                             expected="<=4 byte remaining length",
                             actual=bytes(raw).hex())
        body = b""
        if rem:
            try:
                body = self._read_exact(rem, timeout)
            except TimeoutError as exc:
                raise CheckError("timeout reading packet body",
                                 expected=f"{rem} body bytes",
                                 actual=(bytes(raw) + bytes(exc.args[0])).hex())
            except ConnClosed as exc:
                raise CheckError("connection closed mid packet",
                                 expected=f"{rem} body bytes",
                                 actual=(bytes(raw) + exc.partial).hex())
            raw += body
        pkt = Packet(raw[0], body, bytes(raw))
        self.rx.append(pkt.raw)
        return pkt

    def recv_packet(self, timeout=1.5):
        try:
            pkt = self.try_recv(timeout)
        except ConnClosed:
            raise CheckError("connection closed while waiting for packet",
                             expected="packet", actual=self._history())
        if pkt is None:
            raise CheckError("timeout waiting for packet",
                             expected="packet", actual=self._history())
        return pkt

    def expect_packet(self, first=None, body=None, timeout=1.5):
        pkt = self.recv_packet(timeout=timeout)
        if first is not None and pkt.first != first:
            raise CheckError(
                f"unexpected packet: expected first=0x{first:02x}",
                expected=bytes([first]).hex(),
                actual=pkt.raw.hex())
        if body is not None and pkt.body != body:
            raise CheckError(
                "unexpected packet body",
                expected=(bytes([pkt.first]) + enc_rem(len(body)) + body).hex(),
                actual=pkt.raw.hex())
        return pkt

    def expect_close(self, timeout=1.5):
        deadline = time.time() + timeout
        while True:
            left = deadline - time.time()
            if left <= 0:
                raise CheckError("expected connection close, but still open",
                                 expected="<connection closed>",
                                 actual=self._history())
            try:
                pkt = self.try_recv(min(left, 0.5))
            except ConnClosed:
                return
            if pkt is not None:
                raise CheckError("expected connection close, got a packet",
                                 expected="<connection closed>",
                                 actual=pkt.raw.hex())

    def expect_silence(self, duration=0.25, allow_close=False):
        try:
            pkt = self.try_recv(duration)
        except ConnClosed:
            if allow_close:
                return
            raise CheckError("connection closed unexpectedly",
                             expected="<no packet, connection open>",
                             actual="<closed>")
        if pkt is not None:
            raise CheckError("expected no packet", expected="<silence>",
                             actual=pkt.raw.hex())

    def _history(self):
        return "tx=" + hexs(b"".join(self.tx)) + " rx=" + hexs(b"".join(self.rx))

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass
        self.closed = True

    def abort(self):
        """Abrupt close without DISCONNECT (FIN; set SO_LINGER would RST)."""
        self.close()


# ---- test context ----------------------------------------------------------

class TestContext:
    def __init__(self, port, target):
        self.port = port
        self.target = target
        self.clients = []
        self.test_name = "test"
        self._seq = 0

    def unique(self, stem="x"):
        self._seq += 1
        safe = "".join(c if c.isalnum() or c in "-_" else "_" for c in self.test_name)[:30]
        return f"ct/{safe}/{stem}{self._seq}-{os.getpid()}"

    def client(self, name="c"):
        s = socket.create_connection(("127.0.0.1", self.port), timeout=2.0)
        c = Client(s, name=name)
        self.clients.append(c)
        return c

    def connect(self, client_id=None, clean=True, keepalive=60, name="c",
                will_topic=None, will_msg=None, will_qos=0, will_retain=False,
                username=None, password=None, timeout=1.5):
        if client_id is None:
            client_id = self.unique("cid")
        if isinstance(client_id, str):
            client_id = client_id.encode("utf-8")
        c = self.client(name)
        c.send(connect_packet(client_id, clean=clean, keepalive=keepalive,
                              will_topic=will_topic, will_msg=will_msg,
                              will_qos=will_qos, will_retain=will_retain,
                              username=username, password=password))
        pkt = c.expect_packet(first=0x20, timeout=timeout)
        sp, rc = parse_connack(pkt)
        check_eq(rc, 0, "CONNACK return code must be 0")
        check(sp in (0, 1), "CONNACK session present must be 0 or 1",
              expected="0 or 1", actual=hexs(sp))
        if not clean:
            check(sp in (0, 1), "CONNACK session present must be 0/1")
        return c, sp

    def connect_clean(self, client_id=None, **kw):
        c, sp = self.connect(client_id=client_id, clean=True, **kw)
        check_eq(sp, 0, "clean=1 CONNACK Session Present must be 0")
        return c

    def subscribe(self, client, filters, pid=None, timeout=1.5):
        if pid is None:
            pid = (getattr(client, "_next_pid", 1))
            client._next_pid = pid + 1 if pid < 65535 else 1
        client.send(subscribe_packet(pid, filters))
        pkt = client.expect_packet(first=0x90, timeout=timeout)
        rpid, codes = parse_suback(pkt)
        check_eq(rpid, pid, "SUBACK packet id must match SUBSCRIBE")
        check_eq(len(codes), len(filters), "SUBACK must have one return code per filter")
        for code in codes:
            check(code in (0x00, 0x01, 0x02, 0x80), "SUBACK return code must be 0/1/2/0x80",
                  expected="00|01|02|80", actual=hexs(code))
        return codes

    def subscribe_ok(self, client, filt, qos=0, pid=None):
        codes = self.subscribe(client, [(filt, qos)], pid=pid)
        code = codes[0]
        if code == 0x80:
            raise CheckError("subscription rejected", expected="granted qos", actual="0x80")
        return code

    def cleanup(self):
        for c in self.clients:
            c.close()
        self.clients = []
