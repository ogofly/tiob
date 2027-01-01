from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, puback, pubrec, pubrel, pubcomp, pingreq, disconnect,
    subscribe_packet, unsubscribe_packet, unsubscribe_raw, do_publish,
    parse_unsuback, parse_publish,
)


@test
@covers("MQTT-3.10.4-1", "MQTT-3.10.4-2", "MQTT-3.10.4-4", "MQTT-2.3.1-7")
def unsubscribe_ack_and_stops_delivery(ctx):
    """UNSUBSCRIBE echoes pid via UNSUBACK and stops new message delivery."""
    sub, _ = ctx.connect(clean=True, name="unsub")
    topic = ctx.unique("unsub")
    ctx.subscribe_ok(sub, topic, qos=0)
    sub.send(unsubscribe_packet(44, [topic]))
    pkt = sub.expect_packet(first=0xB0)
    check_eq(pkt.body, (44).to_bytes(2, "big"), "UNSUBACK body must be the packet id")
    check_eq(parse_unsuback(pkt), 44, "UNSUBACK pid")
    pub, _ = ctx.connect(clean=True, name="unsubpub")
    pub.send(packet(0x30, field(topic) + b"after"))
    sub.expect_silence(0.35)


@test
@covers("MQTT-3.10.4-4", "MQTT-3.10.4-5")
def unsubscribe_unknown_filter_still_ack(ctx):
    """UNSUBSCRIBE for a filter not subscribed still gets UNSUBACK with same pid."""
    c, _ = ctx.connect(clean=True, name="unsubunk")
    c.send(unsubscribe_packet(123, [ctx.unique("never")]))
    pkt = c.expect_packet(first=0xB0)
    check_eq(parse_unsuback(pkt), 123, "UNSUBACK pid")


@test
@covers("MQTT-3.10.4-1", "MQTT-3.10.4-2")
def unsubscribe_matches_filter_character_by_character(ctx):
    """UNSUBSCRIBE deletes only exact filter matches; wildcards are not expanded."""
    sub, _ = ctx.connect(clean=True, name="unexact")
    base = ctx.unique("unexact")
    filt = base + "/#"
    topic = base + "/b"
    ctx.subscribe_ok(sub, filt, qos=0)
    # unsubscribe with a topic that matches the filter but is not identical
    sub.send(unsubscribe_packet(1, [base + "/b"]))
    sub.expect_packet(first=0xB0, body=(1).to_bytes(2, "big"))
    pub, _ = ctx.connect(clean=True, name="unexactpub")
    pub.send(packet(0x30, field(topic) + b"still"))
    got = parse_publish(sub.expect_packet(first=0x30))
    check_eq(got["payload"], b"still", "non-identical filter must not delete subscription")
    # now unsubscribe exact filter
    sub.send(unsubscribe_packet(2, [filt]))
    sub.expect_packet(first=0xB0, body=(2).to_bytes(2, "big"))
    pub.send(packet(0x30, field(topic) + b"gone"))
    sub.expect_silence(0.35)


@test
@covers("MQTT-3.10.4-6", "MQTT-3.10.4-4")
def unsubscribe_multiple_filters_single_unsuback(ctx):
    """UNSUBSCRIBE with multiple filters yields exactly one UNSUBACK."""
    sub, _ = ctx.connect(clean=True, name="unmulti")
    base = ctx.unique("unmulti")
    f1, f2 = base + "/a", base + "/b"
    ctx.subscribe(sub, [(f1, 0), (f2, 0)])
    sub.send(unsubscribe_packet(9, [f1, f2]))
    pkt = sub.expect_packet(first=0xB0)
    check_eq(parse_unsuback(pkt), 9, "UNSUBACK pid")
    sub.expect_silence(0.2)


@test
@covers("MQTT-3.10.1-1", "MQTT-2.2.2-1", "MQTT-2.2.2-2")
def unsubscribe_invalid_fixed_flags(ctx):
    """UNSUBSCRIBE fixed header flags must be 0010; other values close."""
    for first in (0xA0, 0xA1, 0xA3, 0xAF, 0xB2):
        c, _ = ctx.connect(clean=True, name=f"unflags{first:02x}")
        c.send(packet(first, b"\x00\x01" + field(ctx.unique("uf"))))
        c.expect_close()


@test
@covers("MQTT-3.10.3-2", "MQTT-4.8.0-1")
def unsubscribe_empty_payload_violation(ctx):
    """UNSUBSCRIBE with no Topic Filter is a protocol violation -> close."""
    c, _ = ctx.connect(clean=True, name="unempty")
    c.send(unsubscribe_raw(1, b""))
    c.expect_close()


@test
@covers("MQTT-2.3.1-1", "MQTT-4.8.0-1")
def unsubscribe_packet_id_zero_rejected(ctx):
    c, _ = ctx.connect(clean=True, name="unpid0")
    c.send(unsubscribe_packet(0, [ctx.unique("up0")]))
    c.expect_close()


@test
@covers("MQTT-3.10.3-1", "MQTT-4.8.0-1")
def unsubscribe_malformed_filter_truncated(ctx):
    """Truncated/contiguously-packed filter in UNSUBSCRIBE is malformed -> close."""
    c, _ = ctx.connect(clean=True, name="untrunc")
    c.send(unsubscribe_raw(1, b"\x00\x05ab"))
    c.expect_close()


@test
@covers("MQTT-3.10.4-3", "MQTT-4.4.0-1", "MQTT-3.3.1-1")
def unsubscribe_completes_inflight_qos1(ctx):
    """Deleting a subscription still completes QoS 1 delivery already started."""
    cid = ctx.unique("uninflight").encode()
    sub, sp = ctx.connect(client_id=cid, clean=False, name="uninflight")
    check_eq(sp, 0, "new persistent session sp=0")
    topic = ctx.unique("uninflight-t")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS0")
    pub, _ = ctx.connect(clean=True, name="uninflightpub")
    do_publish(pub, topic, b"inflight", qos=1, pid=5)
    p1 = parse_publish(sub.expect_packet(first=0x32))
    pid = p1["pid"]
    check(pid != 0, "broker packet id nonzero")
    # unsubscribe while PUBLISH is unacknowledged
    sub.send(unsubscribe_packet(3, [topic]))
    sub.expect_packet(first=0xB0, body=(3).to_bytes(2, "big"))
    # reconnect persistent session: started QoS1 delivery must be completed
    sub.close()
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="uninflight2")
    check_eq(sp, 1, "stored session resumed")
    p2 = parse_publish(sub2.expect_packet(first=0x3A, timeout=1.5))
    check_eq(p2["pid"], pid, "resent with original packet id")
    check_eq(p2["dup"], True, "retransmission sets DUP=1")
    check_eq(p2["payload"], b"inflight", "payload")
    sub2.send(puback(pid))
    sub2.expect_silence(0.25)
    # no new messages after unsubscribe
    do_publish(pub, topic, b"new", qos=1, pid=6)
    sub2.expect_silence(0.35)


@test
@covers("MQTT-3.12.4-1")
def pingreq_pingresp(ctx):
    """Server sends PINGRESP in response to PINGREQ."""
    c, _ = ctx.connect(clean=True, name="ping")
    for _ in range(3):
        c.send(pingreq())
        c.expect_packet(first=0xD0, body=b"")


@test
@covers("MQTT-2.2.2-1", "MQTT-2.2.2-2", "MQTT-4.8.0-1")
def pingreq_bad_flags_or_length(ctx):
    """PINGREQ reserved flags must be 0000 and remaining length 0."""
    for first in (0xC1, 0xC2, 0xCF):
        c, _ = ctx.connect(clean=True, name=f"pingf{first:02x}")
        c.send(bytes([first, 0x00]))
        c.expect_close()
    c, _ = ctx.connect(clean=True, name="pinglen")
    c.send(b"\xc0\x01\x00")
    c.expect_close()


@test
@covers("MQTT-3.14.1-1", "MQTT-2.2.2-1", "MQTT-2.2.2-2", "MQTT-4.8.0-1")
def disconnect_invalid_flags_or_length(ctx):
    """DISCONNECT reserved flags must be zero and remaining length 0."""
    for first in (0xE1, 0xE2, 0xEF):
        c, _ = ctx.connect(clean=True, name=f"discf{first:02x}")
        c.send(bytes([first, 0x00]))
        c.expect_close()
    c, _ = ctx.connect(clean=True, name="disclen")
    c.send(b"\xe0\x01\x00")
    c.expect_close()


@test
@covers("MQTT-3.6.1-1")
def pubrel_bad_fixed_flags_close(ctx):
    """PUBREL fixed header flags must be 0010; other values are malformed."""
    for first in (0x60, 0x61, 0x63, 0x6F):
        c, _ = ctx.connect(clean=True, name=f"relf{first:02x}")
        c.send(packet(first, b"\x00\x01"))
        c.expect_close()


@test
@covers("MQTT-4.3.3-2")
def pubrel_unknown_packet_id_gets_pubcomp(ctx):
    """PUBREL gets PUBCOMP with the same packet id even without matching inbound state."""
    c, _ = ctx.connect(clean=True, name="relunk")
    c.send(pubrel(0x1234))
    c.expect_packet(first=0x70, body=(0x1234).to_bytes(2, "big"))


@test
@covers("MQTT-2.2.2-1", "MQTT-2.2.2-2", "MQTT-4.8.0-1")
def ack_packets_bad_flags_or_length(ctx):
    """PUBACK/PUBREC/PUBCOMP flags must be 0 and length exactly 2."""
    bad_flags = [
        (0x41, b"\x00\x01"), (0x42, b"\x00\x01"), (0x4F, b"\x00\x01"),
        (0x51, b"\x00\x01"), (0x52, b"\x00\x01"), (0x5F, b"\x00\x01"),
        (0x71, b"\x00\x01"), (0x72, b"\x00\x01"), (0x7F, b"\x00\x01"),
    ]
    for idx, (first, body) in enumerate(bad_flags):
        c, _ = ctx.connect(clean=True, name=f"ackf{idx}")
        c.send(packet(first, body))
        c.expect_close()
    bad_lengths = [
        (0x40, b""), (0x40, b"\x00"), (0x40, b"\x00\x01\x02"),
        (0x50, b"\x00"), (0x50, b"\x00\x01\x02"),
        (0x70, b""), (0x70, b"\x00\x01\x02"),
        (0x62, b"\x00"), (0x62, b"\x00\x01\x02"),
    ]
    for idx, (first, body) in enumerate(bad_lengths):
        c, _ = ctx.connect(clean=True, name=f"ackl{idx}")
        c.send(packet(first, body))
        c.expect_close()
