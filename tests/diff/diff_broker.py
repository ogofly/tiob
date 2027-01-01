#!/usr/bin/env python3
"""Differential test: send the same raw MQTT 3.1.1 bytes to Mosquitto 2.1.2 and ./tio,
then compare responses, disconnects and forwarded messages.

Usage:
    python3 tests/diff/diff_broker.py [--bin ./tio] [--mosquitto /opt/homebrew/sbin/mosquitto]

Known, documented differences are listed in ALLOWED with a reason and a validator for
tio's expected behavior. Anything else fails.
"""
import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time

# Differences we accept on purpose. Each entry is (reason, validator(a, b)) where
# `a` is Mosquitto's transcript and `b` is tio's; the validator pins tio's side so
# an allowlisted case cannot hide an unrelated regression.
ALLOWED = {
    "bad protocol level 5": (
        "Mosquitto is MQTT 5 aware and parses the v5 CONNECT; tio supports MQTT 3.1.1 only, "
        "so per OASIS [MQTT-3.1.2-2] it answers CONNACK 0x01 (unacceptable protocol level) and closes",
        lambda a, b: b == [["after", "20020001", True]],
    ),
    "bad protocol name MQIsdp level 3": (
        "Mosquitto still speaks MQTT 3.1; tio supports MQTT 3.1.1 only and answers CONNACK 0x01 "
        "for the unsupported MQTT 3.1 protocol level ([MQTT-3.1.2-1]/[MQTT-3.1.2-2]; deferred)",
        lambda a, b: b == [["after", "20020001", True]],
    ),
}


def free_ports(n):
    """Reserve `n` distinct ephemeral ports at once, then release them together."""
    socks = []
    ports = []
    try:
        for _ in range(n):
            s = socket.socket()
            s.bind(("127.0.0.1", 0))
            socks.append(s)
            ports.append(s.getsockname()[1])
    finally:
        for s in socks:
            s.close()
    return ports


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


class Broker:
    def __init__(self, name, argv, env=None):
        self.name = name
        self.argv = argv
        self.env = env
        self.proc = None
        self.port = None
        self.log = None

    def start(self, port):
        self.port = port
        e = dict(os.environ)
        if self.env:
            e.update(self.env)
        self.log = tempfile.NamedTemporaryFile(prefix=f"diff-{self.name}-", suffix=".log", delete=False)
        self.proc = subprocess.Popen(self.argv, env=e, stdout=self.log, stderr=subprocess.STDOUT)
        if not wait_port(port):
            self.stop()
            raise RuntimeError(f"{self.name} did not listen on {port}; log: {self.log.name}")

    def stop(self):
        if self.proc and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait(timeout=2)
        if self.log:
            self.log.close()
            try:
                if not os.environ.get("DIFF_KEEP_LOGS"):
                    os.unlink(self.log.name)
            except OSError:
                pass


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


def connect_pkt(cid=b"c1", proto=b"MQTT", level=4, flags=0x02, keepalive=60, extra=b""):
    body = field(proto) + bytes([level, flags]) + keepalive.to_bytes(2, "big") + field(cid) + extra
    return pkt(0x10, body)


def subscribe_pkt(pkid, filt, qos=0, kind=0x82):
    return pkt(kind, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))


def subscribe_multi_pkt(pkid, filters, kind=0x82):
    body = pkid.to_bytes(2, "big")
    for filt, qos in filters:
        body += field(filt) + bytes([qos])
    return pkt(kind, body)


def unsubscribe_pkt(pkid, filt, kind=0xA2):
    return pkt(kind, pkid.to_bytes(2, "big") + field(filt))


def publish_pkt(topic, payload=b"x", kind=0x30, pkid=None):
    body = field(topic)
    if pkid is not None:
        body += pkid.to_bytes(2, "big")
    return pkt(kind, body + payload)


PINGREQ = b"\xc0\x00"
DISCONNECT = b"\xe0\x00"


# ---- single-connection scripted cases ---------------------------------------

def read_available(s, idle=0.35, total=2.0):
    out = b""
    eof = False
    end = time.time() + total
    while True:
        left = end - time.time()
        if left <= 0:
            break
        s.settimeout(min(idle, left))
        try:
            d = s.recv(4096)
        except socket.timeout:
            break
        except ConnectionResetError:
            eof = True
            break
        if not d:
            eof = True
            break
        out += d
    return out, eof


def run_script(port, steps):
    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    log = []
    try:
        for step in steps:
            if step[0] == "send":
                try:
                    s.sendall(step[1])
                except (BrokenPipeError, ConnectionResetError):
                    log.append(["send-failed", "", True])
            else:
                data, eof = read_available(s)
                log.append([step[1], data.hex(), eof])
    finally:
        s.close()
    return log


WILL = field(b"w/x") + field(b"bye")
CONNECT_OK = connect_pkt(b"c1")
SCRIPTED = [
    ("first packet is PUBLISH", [("send", publish_pkt(b"a")), ("recv", "after")]),
    ("bad protocol level 5", [("send", connect_pkt(level=5)), ("recv", "after")]),
    ("bad protocol name MQIsdp level 3",
     [("send", connect_pkt(proto=b"MQIsdp", level=3)), ("recv", "after")]),
    ("bad protocol name FOO level 4",
     [("send", connect_pkt(proto=b"FOO")), ("recv", "after")]),
    ("connect empty protocol name", [("send", connect_pkt(proto=b"")), ("recv", "after")]),
    ("empty client id clean=0", [("send", connect_pkt(cid=b"", flags=0)), ("recv", "after")]),
    ("connect reserved flag set", [("send", connect_pkt(flags=0x03)), ("recv", "after")]),
    ("connect password without username",
     [("send", connect_pkt(flags=0x42, extra=field(b"pw"))), ("recv", "after")]),
    ("connect username without value",
     [("send", connect_pkt(flags=0x82)), ("recv", "after")]),
    ("connect password without value",
     [("send", connect_pkt(flags=0xC2, extra=field(b"u"))), ("recv", "after")]),
    ("connect will qos 3",
     [("send", connect_pkt(flags=0x1C, extra=WILL)), ("recv", "after")]),
    ("connect will retain without will",
     [("send", connect_pkt(flags=0x22)), ("recv", "after")]),
    ("connect will qos without will",
     [("send", connect_pkt(flags=0x0A)), ("recv", "after")]),
    ("connect will empty topic",
     [("send", connect_pkt(flags=0x06, extra=field(b"") + field(b"x"))), ("recv", "after")]),
    ("connect will wildcard topic",
     [("send", connect_pkt(flags=0x06, extra=field(b"a/#") + field(b"x"))), ("recv", "after")]),
    ("connect extra bytes", [("send", connect_pkt(extra=b"junk")), ("recv", "after")]),
    ("connect with NUL in client id",
     [("send", connect_pkt(cid=b"a\x00b")), ("recv", "after")]),
    ("connect with control char in client id",
     [("send", connect_pkt(cid=b"a\x01b")), ("recv", "after")]),
    ("connect with noncharacter in client id",
     [("send", connect_pkt(cid=b"a\xef\xbf\xbeb")), ("recv", "after")]),
    ("connect with invalid utf8 client id",
     [("send", connect_pkt(cid=b"\xff")), ("recv", "after")]),
    ("connect with invalid utf8 username",
     [("send", connect_pkt(flags=0x82, extra=field(b"\xff"))), ("recv", "after")]),
    ("connect truncated", [("send", b"\x10\x0a\x00\x04MQTT\x04\x02"), ("recv", "after")]),
    ("connect fragmented across writes",
     [("send", CONNECT_OK[:5]), ("recv", "partial"), ("send", CONNECT_OK[5:]), ("recv", "connack")]),
    ("connect keepalive 0 then ping",
     [("send", connect_pkt(keepalive=0)), ("recv", "connack"),
      ("send", PINGREQ), ("recv", "pingresp")]),
    ("ping before connect", [("send", PINGREQ), ("recv", "after")]),
    ("second connect closes", [("send", CONNECT_OK), ("recv", "connack"),
                               ("send", CONNECT_OK), ("recv", "after")]),
    ("disconnect closes", [("send", CONNECT_OK), ("recv", "connack"),
                           ("send", DISCONNECT), ("recv", "after")]),
    ("sub filter a/#/b closes", [("send", CONNECT_OK), ("recv", "connack"),
                                 ("send", subscribe_pkt(7, b"a/#/b")), ("recv", "after")]),
    ("sub filter a+ closes", [("send", CONNECT_OK), ("recv", "connack"),
                              ("send", subscribe_pkt(7, b"a+")), ("recv", "after")]),
    ("sub filter empty closes", [("send", CONNECT_OK), ("recv", "connack"),
                                 ("send", subscribe_pkt(7, b"")), ("recv", "after")]),
    ("sub filter NUL closes", [("send", CONNECT_OK), ("recv", "connack"),
                               ("send", subscribe_pkt(7, b"a\x00b")), ("recv", "after")]),
    ("sub filter control char closes", [("send", CONNECT_OK), ("recv", "connack"),
                                        ("send", subscribe_pkt(7, b"a\x01b")), ("recv", "after")]),
    ("sub filter invalid utf8 closes", [("send", CONNECT_OK), ("recv", "connack"),
                                        ("send", subscribe_pkt(7, b"\xff")), ("recv", "after")]),
    ("sub qos 3 closes", [("send", CONNECT_OK), ("recv", "connack"),
                          ("send", subscribe_pkt(7, b"a", 3)), ("recv", "after")]),
    ("sub pkid 0 closes", [("send", CONNECT_OK), ("recv", "connack"),
                           ("send", pkt(0x82, b"\x00\x00" + field(b"a") + b"\x00")), ("recv", "after")]),
    ("subscribe qos 2", [("send", CONNECT_OK), ("recv", "connack"),
                         ("send", subscribe_pkt(7, b"a", 2)), ("recv", "suback")]),
    ("subscribe qos 1 then publish qos0",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", subscribe_pkt(1, b"a/b")), ("recv", "suback"),
      ("send", publish_pkt(b"a/b", b"hi")), ("recv", "message")]),
    ("subscribe wrong flags closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", subscribe_pkt(1, b"a", kind=0x80)), ("recv", "after")]),
    ("subscribe no filters closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", pkt(0x82, b"\x00\x01")), ("recv", "after")]),
    ("unsubscribe unknown filter acks",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", unsubscribe_pkt(3, b"nope")), ("recv", "unsuback")]),
    ("unsubscribe no filters closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", pkt(0xA2, b"\x00\x01")), ("recv", "after")]),
    ("unsubscribe invalid filter closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", unsubscribe_pkt(3, b"a/#/b")), ("recv", "after")]),
    ("unsubscribe bad wildcard filter closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", unsubscribe_pkt(3, b"a+")), ("recv", "after")]),
    ("unsubscribe empty filter closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", unsubscribe_pkt(3, b"")), ("recv", "after")]),
    ("unsubscribe NUL filter closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", unsubscribe_pkt(3, b"a\x00b")), ("recv", "after")]),
    ("unsubscribe invalid utf8 filter closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", unsubscribe_pkt(3, b"\xff")), ("recv", "after")]),
    ("unsubscribe pkid 0 closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", pkt(0xA2, b"\x00\x00" + field(b"a"))), ("recv", "after")]),
    ("unsubscribe wrong flags closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", unsubscribe_pkt(3, b"a", kind=0xA0)), ("recv", "after")]),
    ("publish dup on qos0 closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a", b"x", kind=0x38)), ("recv", "after")]),
    ("publish qos3 closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a", b"x", kind=0x36)), ("recv", "after")]),
    ("publish wildcard topic closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a/#", b"x")), ("recv", "after")]),
    ("publish empty topic closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"", b"x")), ("recv", "after")]),
    ("publish NUL topic closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a\x00b", b"x")), ("recv", "after")]),
    ("publish control char topic closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a\x01b", b"x")), ("recv", "after")]),
    ("publish invalid utf8 topic closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"\xff", b"x")), ("recv", "after")]),
    ("publish qos1 is acked",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a", b"x", kind=0x32, pkid=9)), ("recv", "puback")]),
    ("publish qos1 pkid 0",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a", b"x", kind=0x32, pkid=0)), ("recv", "after")]),
    ("publish qos2 deferred closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", publish_pkt(b"a", b"x", kind=0x34, pkid=5)), ("recv", "after")]),
    ("puback valid is ignored",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\x40\x02\x00\x01"), ("recv", "after puback"),
      ("send", PINGREQ), ("recv", "pingresp")]),
    ("puback pkid 0 closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\x40\x02\x00\x00"), ("recv", "after")]),
    ("puback wrong flags closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\x41\x02\x00\x01"), ("recv", "after")]),
    ("puback wrong length closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\x40\x01\x00"), ("recv", "after")]),
    ("pingreq wrong flags closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\xc1\x00"), ("recv", "after")]),
    ("pingreq with body closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\xc0\x01\x00"), ("recv", "after")]),
    ("disconnect wrong flags closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\xe1\x00"), ("recv", "after")]),
    ("disconnect with body closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\xe0\x01\x00"), ("recv", "after")]),
    ("reserved packet type 0 closes",
     [("send", b"\x00\x00"), ("recv", "after")]),
    ("reserved packet type 15 closes",
     [("send", b"\xf0\x00"), ("recv", "after")]),
    ("publish qos2 handshake and dedupe", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", publish_pkt(b"a", b"x", kind=0x34, pkid=7)), ("recv", "pubrec"),
        ("send", publish_pkt(b"a", b"x", kind=0x3C, pkid=7)), ("recv", "pubrec dup"),
        ("send", pkt(0x62, b"\x00\x07")), ("recv", "pubcomp"),
        ("send", pkt(0x62, b"\x00\x07")), ("recv", "pubcomp dup"),
        ("send", PINGREQ), ("recv", "pingresp"),
    ]),
    ("publish qos2 reused pid new message", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", publish_pkt(b"a", b"x", kind=0x34, pkid=7)), ("recv", "pubrec"),
        ("send", pkt(0x62, b"\x00\x07")), ("recv", "pubcomp"),
        ("send", publish_pkt(b"a", b"y", kind=0x34, pkid=7)), ("recv", "pubrec again"),
        ("send", pkt(0x62, b"\x00\x07")), ("recv", "pubcomp again"),
    ]),
    ("unknown pubrel still gets pubcomp", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", pkt(0x62, b"\x12\x34")), ("recv", "pubcomp"),
        ("send", PINGREQ), ("recv", "pingresp"),
    ]),
    ("unknown pubrec gets pubrel", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", pkt(0x50, b"\x00\x09")), ("recv", "pubrel"),
        ("send", pkt(0x70, b"\x00\x09")), ("recv", "after pubcomp?"),
        ("send", PINGREQ), ("recv", "pingresp"),
    ]),
    ("unknown pubcomp is ignored", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", pkt(0x70, b"\x00\x09")),
        ("send", PINGREQ), ("recv", "pingresp"),
    ]),
    ("pubrel wrong flags closes", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", pkt(0x60, b"\x00\x01")), ("recv", "after"),
    ]),
    ("pubrel wrong length closes", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", pkt(0x62, b"\x00\x01\x00")), ("recv", "after"),
    ]),
    ("pubrec wrong flags closes", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", pkt(0x52, b"\x00\x01")), ("recv", "after"),
    ]),
    ("pubcomp wrong flags closes", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", pkt(0x72, b"\x00\x01")), ("recv", "after"),
    ]),
    ("remaining length 5 bytes closes",
     [("send", b"\x30\xff\xff\xff\xff\x01"), ("recv", "after")]),
    ("publish body shorter than topic closes",
     [("send", CONNECT_OK), ("recv", "connack"),
      ("send", b"\x30\x02\x00\x05"), ("recv", "after")]),
    ("retain empty payload clears", [
        ("send", CONNECT_OK), ("recv", "connack"),
        ("send", publish_pkt(b"r/1", b"v", kind=0x31)), ("recv", "after pub"),
        ("send", subscribe_pkt(2, b"r/#")), ("recv", "retained"),
        ("send", publish_pkt(b"r/1", b"", kind=0x31)), ("recv", "live clear"),
        ("send", subscribe_pkt(3, b"r/1")), ("recv", "after resub"),
    ]),
]


# ---- multi-connection scenarios ---------------------------------------------

def mqtt_connect(port, cid):
    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    s.sendall(connect_pkt(cid))
    data, eof = read_available(s)
    assert data == b"\x20\x02\x00\x00", (cid, data.hex(), eof)
    return s


def send_recv(s, pkt_bytes, idle=0.35):
    s.sendall(pkt_bytes)
    return read_available(s, idle=idle)


def scenario_routing(port):
    out = []
    sub = mqtt_connect(port, b"sub")
    out.append(send_recv(sub, subscribe_pkt(1, b"a/+/c"))[0].hex())
    pub = mqtt_connect(port, b"pub")
    pub.sendall(publish_pkt(b"a/b/d", b"no"))
    pub.sendall(publish_pkt(b"a/x/c", b"yes"))
    out.append(read_available(sub)[0].hex())
    out.append(read_available(pub)[0].hex())
    out.append(send_recv(sub, unsubscribe_pkt(6, b"a/+/c"))[0].hex())
    pub.sendall(publish_pkt(b"a/x/c", b"again"))
    out.append(read_available(sub)[0].hex())
    sub.close()
    pub.close()
    return out


def scenario_retained(port):
    out = []
    pub = mqtt_connect(port, b"pub")
    out.append(send_recv(pub, publish_pkt(b"r/1", b"v", kind=0x31))[0].hex())
    sub = mqtt_connect(port, b"sub")
    out.append(send_recv(sub, subscribe_pkt(3, b"r/7"))[0].hex())
    out.append(send_recv(sub, subscribe_pkt(3, b"r/#"))[0].hex())
    pub.sendall(publish_pkt(b"r/1", b"v2", kind=0x31))
    out.append(read_available(sub)[0].hex())
    late = mqtt_connect(port, b"late")
    out.append(send_recv(late, subscribe_pkt(4, b"r/1"))[0].hex())
    pub.sendall(publish_pkt(b"r/1", b"", kind=0x31))
    out.append(read_available(sub)[0].hex())
    out.append(send_recv(late, unsubscribe_pkt(5, b"r/1"))[0].hex())
    sub.close()
    late.close()
    pub.close()
    return out


def scenario_overlap(port):
    out = []
    sub = mqtt_connect(port, b"sub")
    out.append(send_recv(sub, subscribe_pkt(1, b"a/#"))[0].hex())
    out.append(send_recv(sub, subscribe_pkt(2, b"a/b"))[0].hex())
    pub = mqtt_connect(port, b"pub")
    pub.sendall(publish_pkt(b"a/b", b"hi"))
    out.append(read_available(sub)[0].hex())
    sub.close()
    pub.close()
    return out


def scenario_multi_subscribe(port):
    out = []
    pub = mqtt_connect(port, b"mspub")
    pub.sendall(publish_pkt(b"mf/a", b"1", kind=0x31))
    pub.sendall(publish_pkt(b"mf/b", b"2", kind=0x31))
    pub.sendall(PINGREQ)
    out.append(read_available(pub)[0].hex())  # PINGRESP orders the retained writes before subscribing
    sub = mqtt_connect(port, b"msub")
    req = subscribe_multi_pkt(7, [(b"mf/a", 0), (b"mf/#", 0)])
    out.append(send_recv(sub, req)[0].hex())
    out.append(send_recv(sub, subscribe_pkt(8, b"mf/#"))[0].hex())
    pub.sendall(publish_pkt(b"mf/a", b"3"))
    out.append(read_available(sub)[0].hex())
    out.append(send_recv(sub, unsubscribe_pkt(9, b"mf/a"))[0].hex())
    out.append(send_recv(sub, unsubscribe_pkt(10, b"mf/#"))[0].hex())
    pub.sendall(publish_pkt(b"mf/a", b"4"))
    out.append(read_available(sub)[0].hex())
    sub.close()
    pub.close()
    return out


def scenario_large_payload(port):
    out = []
    sub = mqtt_connect(port, b"bigsub")
    out.append(send_recv(sub, subscribe_pkt(1, b"big/#"))[0].hex())
    pub = mqtt_connect(port, b"bigpub")
    payload = bytes([65 + (i % 26) for i in range(10000)])
    pub.sendall(publish_pkt(b"big/one", payload))
    got, eof = read_available(sub, idle=0.5, total=3.0)
    out.append([got.hex(), eof])
    sub.close()
    pub.close()
    return out


def connect_with_will_custom(port, cid, flags=0x06, topic=b"w/x", payload=b"bye"):
    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    extra = field(topic) + field(payload)
    s.sendall(connect_pkt(cid, flags=flags, extra=extra))
    data, eof = read_available(s)
    assert data == b"\x20\x02\x00\x00", (cid, data.hex(), eof)
    return s


def scenario_will(port):
    out = []
    watch = mqtt_connect(port, b"watch")
    out.append(send_recv(watch, subscribe_pkt(1, b"w/#"))[0].hex())
    # Abnormal close: no DISCONNECT -> will is published.
    victim = connect_with_will_custom(port, b"v1")
    victim.close()
    out.append(read_available(watch)[0].hex())
    # Clean DISCONNECT: no will.
    victim = connect_with_will_custom(port, b"v2")
    victim.sendall(DISCONNECT)
    victim.close()
    out.append(read_available(watch, idle=0.35)[0].hex())
    watch.close()
    return out


def scenario_will_retained(port):
    out = []
    watch = mqtt_connect(port, b"wret")
    out.append(send_recv(watch, subscribe_pkt(1, b"gw/#"))[0].hex())
    # flags: clean=1 (0x02) | will flag (0x04) | will retain (0x20) = 0x26
    victim = connect_with_will_custom(port, b"wrv", flags=0x26,
                                      topic=b"gw/x", payload=b"bye")
    victim.close()
    out.append(read_available(watch)[0].hex())
    late = mqtt_connect(port, b"wlate")
    out.append(send_recv(late, subscribe_pkt(2, b"gw/#"))[0].hex())
    watch.close()
    late.close()
    return out


def scenario_keepalive_timeout(port):
    watch = mqtt_connect(port, b"watch")
    send_recv(watch, subscribe_pkt(1, b"w/#"))
    v = socket.create_connection(("127.0.0.1", port), timeout=2.0)
    v.sendall(connect_pkt(b"v1", flags=0x06, keepalive=1, extra=WILL))
    read_available(v)
    got, _ = read_available(watch, idle=2.0, total=2.5)
    closed = False
    v.settimeout(1.0)
    try:
        closed = v.recv(1) == b""
    except (ConnectionResetError, socket.timeout, OSError):
        closed = False
    v.close()
    watch.close()
    return [got.hex(), closed]


SCENARIOS = [
    ("routing and unsubscribe", scenario_routing),
    ("retained replay, live and clear", scenario_retained),
    ("overlapping subscriptions", scenario_overlap),
    ("multi-filter subscribe and unsubscribe", scenario_multi_subscribe),
    ("large payload across reads", scenario_large_payload),
    ("will on abnormal close, none on DISCONNECT", scenario_will),
    ("retained will delivered to late subscriber", scenario_will_retained),
    ("keepalive timeout fires will", scenario_keepalive_timeout),
]


def check_case(name, a, b):
    if a == b:
        return 0
    if name in ALLOWED:
        reason, validator = ALLOWED[name]
        if validator(a, b):
            print(f"allow: {name} -- {reason}")
            return 0
        print(f"FAIL: {name} (listed in ALLOWED but tio output does not match the documented difference)")
        print(f"  mosquitto: {a}")
        print(f"  tio      : {b}")
        return 1
    print(f"FAIL: {name}")
    print(f"  mosquitto: {a}")
    print(f"  tio      : {b}")
    return 1


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--mosquitto", default="/opt/homebrew/sbin/mosquitto")
    args = ap.parse_args()

    mosq = args.mosquitto if os.path.exists(args.mosquitto) else shutil.which("mosquitto")
    if not mosq:
        print("SKIP: mosquitto binary not found")
        return 2
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2

    p_mosq, p_tio = free_ports(2)
    mosq_broker = Broker("mosquitto", [mosq, "-p", str(p_mosq)])
    tio_broker = Broker("tio", [os.path.abspath(args.bin)], env={"PORT": str(p_tio)})
    failures = 0
    checked = 0
    try:
        mosq_broker.start(p_mosq)
        tio_broker.start(p_tio)

        for name, steps in SCRIPTED:
            a = run_script(p_mosq, steps)
            b = run_script(p_tio, steps)
            checked += 1
            failures += check_case(name, a, b)

        for name, fn in SCENARIOS:
            a = fn(p_mosq)
            b = fn(p_tio)
            checked += 1
            failures += check_case(name, a, b)
    finally:
        mosq_broker.stop()
        tio_broker.stop()

    print(f"diff: {checked} cases, {failures} unexpected difference(s)")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
