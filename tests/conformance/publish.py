from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, publish_packet, puback, pubrec, pubrel, pubcomp,
    parse_publish,
)


@test
@covers("MQTT-3.3.4-1", "MQTT-3.3.1-9", "MQTT-4.3.1-1", "MQTT-2.3.1-5",
        "MQTT-4.5.0-1", "MQTT-3.3.2-1")
def publish_qos0_roundtrip(ctx):
    """QoS 0 PUBLISH: no ack, delivered QoS0 DUP=0 RETAIN=0 with topic/payload intact."""
    sub, _ = ctx.connect(clean=True, name="q0sub")
    topic = ctx.unique("q0")
    ctx.subscribe_ok(sub, topic, qos=0)
    pub, _ = ctx.connect(clean=True, name="q0pub")
    pub.send(publish_packet(topic, b"hello-qos0", qos=0))
    pub.expect_silence(0.25)
    got = parse_publish(sub.expect_packet(first=0x30))
    check_eq(got["topic"], topic.encode(), "topic")
    check_eq(got["payload"], b"hello-qos0", "payload")
    check_eq(got["qos"], 0, "delivered QoS")
    check_eq(got["dup"], False, "QoS0 DUP must be 0")
    check_eq(got["retain"], False, "live delivery RETAIN must be 0")
    check_eq(got["pid"], None, "QoS0 PUBLISH must not contain packet id")


@test
@covers("MQTT-3.3.4-1", "MQTT-2.3.1-6", "MQTT-4.3.2-2", "MQTT-3.3.2-1")
def publish_qos1_ack_and_forward(ctx):
    """Inbound QoS 1: PUBACK echoes packet id; message forwarded at granted QoS."""
    sub, _ = ctx.connect(clean=True, name="q1sub")
    topic = ctx.unique("q1")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    pub, _ = ctx.connect(clean=True, name="q1pub")
    pub.send(publish_packet(topic, b"hello-qos1", qos=1, pid=21))
    pub.expect_packet(first=0x40, body=(21).to_bytes(2, "big"))
    got = parse_publish(sub.expect_packet(timeout=1.5))
    check_eq(got["topic"], topic.encode(), "topic")
    check_eq(got["payload"], b"hello-qos1", "payload")
    check_eq(got["qos"], min(1, grant), "delivered QoS = min(1, grant)")
    if got["qos"] == 1:
        sub.send(puback(got["pid"]))


@test
@covers("MQTT-3.3.4-1", "MQTT-2.3.1-6", "MQTT-4.3.3-2")
def publish_qos2_pubrec_and_complete(ctx):
    """Inbound QoS 2: PUBREC echoes packet id, PUBREL->PUBCOMP, delivery once."""
    sub, _ = ctx.connect(clean=True, name="q2sub")
    topic = ctx.unique("q2")
    grant = ctx.subscribe_ok(sub, topic, qos=2)
    pub, _ = ctx.connect(clean=True, name="q2pub")
    pub.send(publish_packet(topic, b"hello-qos2", qos=2, pid=9))
    pub.expect_packet(first=0x50, body=(9).to_bytes(2, "big"))
    pub.send(pubrel(9))
    pub.expect_packet(first=0x70, body=(9).to_bytes(2, "big"))
    got = parse_publish(sub.expect_packet(timeout=1.5))
    check_eq(got["topic"], topic.encode(), "topic")
    check_eq(got["payload"], b"hello-qos2", "payload")
    check_eq(got["qos"], min(2, grant), "delivered QoS = min(2, grant)")


@test
@covers("MQTT-3.3.1-4", "MQTT-4.8.0-1")
def publish_qos3_invalid_closes(ctx):
    """PUBLISH fixed header QoS bits 11 is malformed -> close."""
    for first in (0x36, 0x3E):
        c, _ = ctx.connect(clean=True, name=f"q3-{first:02x}")
        c.send(packet(first, field(ctx.unique("q3")) + b"\x00\x01x"))
        c.expect_close()


@test
@covers("MQTT-3.3.2-2", "MQTT-4.7.1-1", "MQTT-4.8.0-1")
def publish_topic_wildcards_rejected(ctx):
    """PUBLISH Topic Name must not contain + or #."""
    for topic in ("a/+/b", "a/#", "#", "+", "a/b+"):
        c, _ = ctx.connect(clean=True, name="wild")
        c.send(publish_packet(topic, b"x", qos=0))
        c.expect_close()


@test
@covers("MQTT-4.7.3-1", "MQTT-3.3.2-1", "MQTT-4.8.0-1")
def publish_empty_topic_rejected(ctx):
    """PUBLISH Topic Name must be at least one character long."""
    for qos, pid in ((0, None), (1, 3), (2, 4)):
        c, _ = ctx.connect(clean=True, name=f"emptyt{qos}")
        c.send(publish_packet(b"", b"x", qos=qos, pid=pid))
        c.expect_close()


@test
@covers("MQTT-3.3.2-1", "MQTT-4.8.0-1")
def publish_malformed_variable_header(ctx):
    """Truncated/missing PUBLISH topic or packet id is malformed -> close."""
    cases = [
        packet(0x30, b""),
        packet(0x30, b"\x00"),
        packet(0x30, b"\x00\x05ab"),          # topic length beyond remaining
        packet(0x32, field(b"t")),           # QoS1 missing packet id
        packet(0x34, field(b"t")),           # QoS2 missing packet id
        packet(0x32, field(b"t") + b"\x01"),  # QoS1 packet id truncated
    ]
    for idx, raw in enumerate(cases):
        c, _ = ctx.connect(clean=True, name=f"malpub{idx}")
        c.send(raw)
        c.expect_close()


@test
@covers("MQTT-2.3.1-1", "MQTT-4.8.0-1")
def publish_packet_id_zero_rejected(ctx):
    """PUBLISH QoS>0 with Packet Identifier 0 is malformed -> close."""
    for qos, first in ((1, 0x32), (2, 0x34)):
        c, _ = ctx.connect(clean=True, name=f"pid0q{qos}")
        c.send(packet(first, field(ctx.unique("pid0")) + b"\x00\x00p"))
        c.expect_close()


@test
@covers("MQTT-3.3.1-3", "MQTT-3.3.1-1")
def publish_incoming_dup_not_propagated(ctx):
    """Incoming DUP flag is not copied; first outbound delivery has DUP=0."""
    sub, _ = ctx.connect(clean=True, name="dupsub")
    topic = ctx.unique("dup")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0; cannot observe QoS1 outbound DUP")
    pub, _ = ctx.connect(clean=True, name="duppub")
    pub.send(publish_packet(topic, b"dup-in", qos=1, dup=True, pid=12))
    pub.expect_packet(first=0x40, body=(12).to_bytes(2, "big"))
    got = parse_publish(sub.expect_packet(first=0x32))
    check_eq(got["dup"], False, "first outgoing delivery must have DUP=0")
    check_eq(got["qos"], 1, "outgoing QoS")
    check_eq(got["payload"], b"dup-in", "payload")
    sub.send(puback(got["pid"]))


@test
@covers("MQTT-3.3.1-2", "MQTT-4.3.1-1", "MQTT-2.3.1-5", "MQTT-3.8.4-6")
def publish_qos0_outgoing_dup_zero(ctx):
    """QoS 0 output has DUP=0 and no packet id regardless of publish/subscription QoS."""
    sub, _ = ctx.connect(clean=True, name="q0out")
    topic = ctx.unique("q0out")
    grant = ctx.subscribe_ok(sub, topic, qos=0)
    check_eq(grant, 0, "requested QoS0 grant")
    pub, _ = ctx.connect(clean=True, name="q0outpub")
    # inbound QoS1 downgraded to QoS0
    pub.send(publish_packet(topic, b"down", qos=1, pid=3))
    pub.expect_packet(first=0x40, body=(3).to_bytes(2, "big"))
    got = parse_publish(sub.expect_packet(first=0x30))
    check_eq(got["qos"], 0, "delivered QoS 0")
    check_eq(got["dup"], False, "QoS0 DUP=0")
    check_eq(got["pid"], None, "QoS0 has no packet id")
    check_eq(got["payload"], b"down", "payload")
    # inbound QoS0
    pub.send(publish_packet(topic, b"plain", qos=0))
    got2 = parse_publish(sub.expect_packet(first=0x30))
    check_eq(got2["dup"], False, "QoS0 DUP=0")
    check_eq(got2["pid"], None, "QoS0 has no packet id")
    check_eq(got2["payload"], b"plain", "payload")


@test
@covers("MQTT-4.3.2-2", "MQTT-2.3.1-6")
def publish_qos1_same_pid_after_puback_is_new(ctx):
    """After PUBACK, a PUBLISH with the same packet id is a new publication."""
    sub, _ = ctx.connect(clean=True, name="reusepub")
    topic = ctx.unique("reuse")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    pub, _ = ctx.connect(clean=True, name="reusepub2")
    pub.send(publish_packet(topic, b"first", qos=1, pid=7))
    pub.expect_packet(first=0x40, body=(7).to_bytes(2, "big"))
    g1 = parse_publish(sub.expect_packet(first=0x32))
    sub.send(puback(g1["pid"]))
    pub.send(publish_packet(topic, b"second", qos=1, pid=7, dup=False))
    pub.expect_packet(first=0x40, body=(7).to_bytes(2, "big"))
    g2 = parse_publish(sub.expect_packet(first=0x32))
    check_eq(g1["payload"], b"first", "first payload")
    check_eq(g2["payload"], b"second", "second payload")
    sub.send(puback(g2["pid"]))
