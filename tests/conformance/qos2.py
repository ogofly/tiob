import time

from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, publish_packet, puback, pubrec, pubrel, pubcomp,
    disconnect, parse_publish,
)


def _complete_outbound_ack(sub, p):
    if p["qos"] == 1:
        sub.send(puback(p["pid"]))
    elif p["qos"] == 2:
        sub.send(pubrec(p["pid"]))
        sub.expect_packet(first=0x62, body=p["pid"].to_bytes(2, "big"))
        sub.send(pubcomp(p["pid"]))


def _inbound_qos2_full(pub, topic, payload, pid):
    pub.send(publish_packet(topic, payload, qos=2, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    pub.send(pubrel(pid))
    pub.expect_packet(first=0x70, body=pid.to_bytes(2, "big"))


@test
@covers("MQTT-4.3.3-2", "MQTT-2.3.1-6", "MQTT-3.3.4-1")
def qos2_inbound_duplicate_publish_not_delivered_twice(ctx):
    """Duplicate PUBLISH with same pid before PUBREL: PUBREC each time, deliver once."""
    sub, _ = ctx.connect(clean=True, name="q2insub")
    topic = ctx.unique("q2in")
    grant = ctx.subscribe_ok(sub, topic, qos=2)
    pub, _ = ctx.connect(clean=True, name="q2inpub")
    pid = 42
    pub.send(publish_packet(topic, b"once", qos=2, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    # duplicate retransmission before PUBREL must get PUBREC, no duplicate delivery
    pub.send(publish_packet(topic, b"once", qos=2, dup=True, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    pub.send(pubrel(pid))
    pub.expect_packet(first=0x70, body=pid.to_bytes(2, "big"))
    p1 = parse_publish(sub.expect_packet(timeout=1.5))
    check_eq(p1["payload"], b"once", "delivered payload")
    check_eq(p1["qos"], min(2, grant), "delivered QoS")
    _complete_outbound_ack(sub, p1)
    sub.expect_silence(0.3)
    # after PUBCOMP the same packet id is a new publication
    pub.send(publish_packet(topic, b"again", qos=2, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    pub.send(pubrel(pid))
    pub.expect_packet(first=0x70, body=pid.to_bytes(2, "big"))
    p2 = parse_publish(sub.expect_packet(timeout=1.5))
    check_eq(p2["payload"], b"again", "new publication after PUBCOMP")
    _complete_outbound_ack(sub, p2)


@test
@covers("MQTT-4.3.3-2", "MQTT-2.3.1-6")
def qos2_inbound_pubrel_pubcomp_same_pid(ctx):
    """PUBREL gets PUBCOMP with same pid; duplicate PUBREL is answered idempotently."""
    c, _ = ctx.connect(clean=True, name="q2rel")
    c.send(pubrel(0x1234))
    c.expect_packet(first=0x70, body=(0x1234).to_bytes(2, "big"))
    c.send(pubrel(0x1234))
    c.expect_packet(first=0x70, body=(0x1234).to_bytes(2, "big"))


@test
@covers("MQTT-3.1.2-4", "MQTT-4.1.0-1", "MQTT-4.3.3-2")
def qos2_inbound_pending_survives_clean0_reconnect(ctx):
    """clean=0 session keeps inbound QoS2 pending across reconnect until PUBREL."""
    cid = ctx.unique("q2pend").encode()
    sub, _ = ctx.connect(clean=True, name="q2pendsub")
    topic = ctx.unique("q2pend")
    grant = ctx.subscribe_ok(sub, topic, qos=2)
    pub, _ = ctx.connect(client_id=cid, clean=False, name="q2pend")
    pid = 9
    pub.send(publish_packet(topic, b"pending", qos=2, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    pub.close()
    time.sleep(0.05)
    pub2, sp = ctx.connect(client_id=cid, clean=False, name="q2pend2")
    check_eq(sp, 1, "persistent session resumed")
    # pending was not delivered yet (or at most once after PUBREL); complete it now
    pub2.send(pubrel(pid))
    pub2.expect_packet(first=0x70, body=pid.to_bytes(2, "big"))
    p = parse_publish(sub.expect_packet(timeout=1.5))
    check_eq(p["payload"], b"pending", "payload delivered once after PUBREL")
    check_eq(p["qos"], min(2, grant), "delivery QoS")
    _complete_outbound_ack(sub, p)
    sub.expect_silence(0.3)


@test
@covers("MQTT-3.1.2-6", "MQTT-3.2.2-1", "MQTT-3.2.2-3")
def qos2_inbound_clean1_discards_pending(ctx):
    """clean=1 discards inbound QoS2 pending state."""
    cid = ctx.unique("q2clean").encode()
    sub, _ = ctx.connect(clean=True, name="q2clsub")
    topic = ctx.unique("q2clean")
    ctx.subscribe_ok(sub, topic, qos=2)
    pub, _ = ctx.connect(client_id=cid, clean=True, name="q2clean")
    pid = 13
    pub.send(publish_packet(topic, b"discard", qos=2, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    pub.close()
    time.sleep(0.05)
    pub2, sp = ctx.connect(client_id=cid, clean=True, name="q2clean2")
    check_eq(sp, 0, "clean=1 session present 0")
    pub2.send(pubrel(pid))
    pub2.expect_packet(first=0x70, body=pid.to_bytes(2, "big"))
    sub.expect_silence(0.4)


@test
@covers("MQTT-4.3.3-1", "MQTT-2.3.1-4", "MQTT-2.3.1-6", "MQTT-3.3.1-3")
def qos2_outbound_handshake(ctx):
    """Outbound QoS2: PUBLISH DUP=0 -> PUBREC -> PUBREL same pid -> PUBCOMP."""
    cid = ctx.unique("q2out").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q2out")
    topic = ctx.unique("q2out")
    grant = ctx.subscribe_ok(sub, topic, qos=2)
    if grant != 2:
        raise SkipTest("broker granted QoS < 2; cannot observe outbound QoS2")
    pub, _ = ctx.connect(clean=True, name="q2outpub")
    _inbound_qos2_full(pub, topic, b"handshake", 1)
    p = parse_publish(sub.expect_packet(first=0x34))
    check_eq(p["qos"], 2, "outbound QoS2")
    check_eq(p["dup"], False, "first send DUP=0")
    pid = p["pid"]
    check(pid not in (None, 0), "packet id nonzero")
    sub.send(pubrec(pid))
    sub.expect_packet(first=0x62, body=pid.to_bytes(2, "big"))
    sub.send(pubcomp(pid))
    sub.expect_silence(0.3)


@test
@covers("MQTT-4.4.0-1", "MQTT-3.3.1-1", "MQTT-4.3.3-1")
def qos2_outbound_reconnect_after_publish_resends_dup(ctx):
    """clean=0 reconnect while awaiting PUBREC resends PUBLISH DUP=1 same pid."""
    cid = ctx.unique("q2res").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q2res")
    topic = ctx.unique("q2res")
    grant = ctx.subscribe_ok(sub, topic, qos=2)
    if grant != 2:
        raise SkipTest("broker granted QoS < 2")
    pub, _ = ctx.connect(clean=True, name="q2resp")
    _inbound_qos2_full(pub, topic, b"resend", 2)
    p1 = parse_publish(sub.expect_packet(first=0x34))
    pid = p1["pid"]
    sub.close()
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="q2res2")
    check_eq(sp, 1, "session resumed")
    p2 = parse_publish(sub2.expect_packet(first=0x3C))
    check_eq(p2["pid"], pid, "original pid")
    check_eq(p2["dup"], True, "DUP=1")
    check_eq(p2["payload"], b"resend", "payload")
    sub2.send(pubrec(pid))
    sub2.expect_packet(first=0x62, body=pid.to_bytes(2, "big"))
    sub2.send(pubcomp(pid))
    sub2.expect_silence(0.25)


@test
@covers("MQTT-4.4.0-1", "MQTT-4.3.3-1")
def qos2_outbound_reconnect_after_pubrec_resends_pubrel_not_publish(ctx):
    """After PUBREC, reconnect resends PUBREL with same pid and must not resend PUBLISH."""
    cid = ctx.unique("q2rel2").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q2rel2")
    topic = ctx.unique("q2rel2")
    grant = ctx.subscribe_ok(sub, topic, qos=2)
    if grant != 2:
        raise SkipTest("broker granted QoS < 2")
    pub, _ = ctx.connect(clean=True, name="q2rel2p")
    _inbound_qos2_full(pub, topic, b"pubrel", 3)
    p = parse_publish(sub.expect_packet(first=0x34))
    pid = p["pid"]
    sub.send(pubrec(pid))
    rel = sub.expect_packet(first=0x62, body=pid.to_bytes(2, "big"))
    sub.close()
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="q2rel2b")
    check_eq(sp, 1, "session resumed")
    pkt = sub2.recv_packet(timeout=1.5)
    check_eq(pkt.first, 0x62, "resend must be PUBREL not PUBLISH")
    check_eq(pkt.body, pid.to_bytes(2, "big"), "PUBREL same pid")
    sub2.expect_silence(0.3)
    sub2.send(pubcomp(pid))
    sub2.expect_silence(0.3)


@test
@covers("MQTT-4.3.3-2", "MQTT-2.3.1-6")
def qos2_inbound_duplicate_publish_dup0_before_pubrel(ctx):
    """Any subsequent PUBLISH with same pid before PUBREL gets PUBREC (even DUP=0)."""
    sub, _ = ctx.connect(clean=True, name="q2dup0sub")
    topic = ctx.unique("q2dup0")
    grant = ctx.subscribe_ok(sub, topic, qos=2)
    pub, _ = ctx.connect(clean=True, name="q2dup0pub")
    pid = 43
    pub.send(publish_packet(topic, b"m", qos=2, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    pub.send(publish_packet(topic, b"m", qos=2, dup=False, pid=pid))
    pub.expect_packet(first=0x50, body=pid.to_bytes(2, "big"))
    pub.send(pubrel(pid))
    pub.expect_packet(first=0x70, body=pid.to_bytes(2, "big"))
    p = parse_publish(sub.expect_packet(timeout=1.5))
    check_eq(p["payload"], b"m", "delivered once")
    check_eq(p["qos"], min(2, grant), "delivery QoS")
    _complete_outbound_ack(sub, p)
    sub.expect_silence(0.3)
