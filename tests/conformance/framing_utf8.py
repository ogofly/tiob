from peer import (
    CheckError, check, check_eq, test, covers,
    connect_packet, field, packet, publish_packet, subscribe_packet,
    parse_publish, parse_connack, parse_suback, pingreq, disconnect,
)


@test
@covers("MQTT-7.1.1-1")
def framing_split_byte_by_byte(ctx):
    """TCP ordered stream: a packet fed one byte at a time must decode identically."""
    c = ctx.client("split")
    data = connect_packet(ctx.unique("split"), clean=True)
    for b in data:
        c.send(bytes([b]))
    pkt = c.expect_packet(first=0x20)
    sp, rc = parse_connack(pkt)
    check_eq(rc, 0, "CONNACK return code")
    # PINGREQ split byte by byte
    c.send(b"\xc0")
    c.send(b"\x00")
    c.expect_packet(first=0xD0, body=b"")


@test
@covers("MQTT-3.2.0-1", "MQTT-3.8.4-1", "MQTT-3.12.4-1")
def framing_coalesced_packets(ctx):
    """Multiple MQTT packets in one TCP write are processed in order."""
    c = ctx.client("coalesce")
    cid = ctx.unique("coal").encode()
    sub = ctx.unique("coal-sub")
    blob = (connect_packet(cid, clean=True) + pingreq() +
            subscribe_packet(7, [(sub, 0)]))
    c.send(blob)
    p1 = c.recv_packet()
    sp, rc = parse_connack(p1)
    check_eq(rc, 0, "first server packet after CONNECT must be CONNACK 0")
    check_eq(p1.first, 0x20, "first server packet must be CONNACK")
    c.expect_packet(first=0xD0, body=b"")
    p3 = c.expect_packet(first=0x90)
    pid, codes = parse_suback(p3)
    check_eq(pid, 7, "SUBACK pid")
    check_eq(len(codes), 1, "SUBACK code count")


@test
@covers("MQTT-3.3.2-1", "MQTT-4.3.2-2")
def framing_large_publish_roundtrip(ctx):
    """>4 KiB PUBLISH survives fragmented send and is forwarded intact."""
    sub, _ = ctx.connect(clean=True, name="sub")
    topic = ctx.unique("large")
    ctx.subscribe_ok(sub, topic, qos=1)
    pub, _ = ctx.connect(clean=True, name="pub")
    payload = bytes((i * 37) & 0xFF for i in range(9000))
    pkt = publish_packet(topic, payload, qos=1, pid=11)
    for i in range(0, len(pkt), 777):
        pub.send(pkt[i:i + 777])
    pub.expect_packet(first=0x40, body=(11).to_bytes(2, "big"), timeout=3.0)
    got = parse_publish(sub.expect_packet(first=0x32, timeout=3.0))
    check_eq(got["topic"], topic.encode(), "forwarded topic")
    check_eq(got["payload"], payload, "forwarded payload length/content")
    check_eq(got["qos"], 1, "forwarded QoS")
    check_eq(got["pid"] is not None and got["pid"] != 0, True, "broker assigned nonzero pid")
    sub.send(packet(0x40, got["pid"].to_bytes(2, "big")))


@test
@covers("MQTT-4.8.0-1")
def framing_truncated_packet_then_disconnect(ctx):
    """A half-sent packet followed by TCP close must not be executed or crash broker."""
    c, _ = ctx.connect(clean=True, name="trunc")
    # partial PUBLISH fixed header + topic length, then abrupt close
    c.send(b"\x30\x0a\x00\x05ab")
    c.close()
    # broker still serves a fresh client
    ok, sp = ctx.connect(clean=True, name="after")
    check_eq(sp, 0, "fresh session present")
    ok.send(pingreq())
    ok.expect_packet(first=0xD0, body=b"")


@test
@covers("MQTT-4.8.0-1")
def framing_malformed_remaining_length(ctx):
    """Remaining Length longer than 4 bytes is malformed -> close connection."""
    c, _ = ctx.connect(clean=True, name="rl")
    c.send(b"\x30\xff\xff\xff\xff\x01")
    c.expect_close()


@test
@covers("MQTT-2.2.2-1", "MQTT-2.2.2-2", "MQTT-4.8.0-1")
def framing_reserved_packet_types(ctx):
    """Packet types 0 and 15 are reserved/forbidden -> close connection."""
    for first in (0x00, 0x01, 0xF0, 0xFF):
        c, _ = ctx.connect(clean=True, name=f"res{first:02x}")
        c.send(bytes([first, 0x00]))
        c.expect_close()


@test
@covers("MQTT-1.5.3-1", "MQTT-3.1.3-4", "MQTT-3.1.3-10", "MQTT-3.1.3-11",
        "MQTT-3.3.2-1", "MQTT-3.8.3-1", "MQTT-3.10.3-1")
def utf8_illformed_rejected(ctx):
    """Ill-formed UTF-8 (including surrogate U+D800) in any UTF-8 string closes connection."""
    bad = [b"\xed\xa0\x80", b"\xc3\x28", b"\xc0\xaf", b"\x80"]
    # CONNECT client id, will topic, username
    for idx, s in enumerate(bad):
        c = ctx.client(f"badcid{idx}")
        c.send(connect_packet(b"cid" + s, clean=True))
        c.expect_close()
        c = ctx.client(f"badwill{idx}")
        flags_payload = connect_packet(b"cid", clean=True, will_topic=b"w/" + s,
                                       will_msg=b"m", will_qos=0)
        c.send(flags_payload)
        c.expect_close()
        c = ctx.client(f"baduser{idx}")
        c.send(connect_packet(b"cid", clean=True, username=b"u" + s))
        c.expect_close()
    # PUBLISH topic and SUBSCRIBE/UNSUBSCRIBE filters on an established connection
    for idx, s in enumerate(bad):
        c, _ = ctx.connect(clean=True, name=f"pub{idx}")
        c.send(publish_packet(b"t/" + s, b"x", qos=0))
        c.expect_close()
        c, _ = ctx.connect(clean=True, name=f"sub{idx}")
        c.send(subscribe_packet(1, [(b"t/" + s, 0)]))
        c.expect_close()
        c, _ = ctx.connect(clean=True, name=f"unsub{idx}")
        c.send(packet(0xA2, (1).to_bytes(2, "big") + field(b"t/" + s)))
        c.expect_close()


@test
@covers("MQTT-1.5.3-2", "MQTT-4.7.3-2", "MQTT-3.1.3-4", "MQTT-3.3.2-1",
        "MQTT-3.8.3-1", "MQTT-3.10.3-1")
def utf8_nul_rejected(ctx):
    """NUL U+0000 in any UTF-8 string is forbidden -> close connection."""
    for where in ("cid", "will_topic", "username"):
        c = ctx.client(f"nul-{where}")
        if where == "cid":
            c.send(connect_packet(b"cid\x00x", clean=True))
        elif where == "will_topic":
            c.send(connect_packet(b"cid", clean=True, will_topic=b"w/\x00",
                                  will_msg=b"m"))
        else:
            c.send(connect_packet(b"cid", clean=True, username=b"u\x00"))
        c.expect_close()
    for kind in ("publish", "subscribe", "unsubscribe"):
        c, _ = ctx.connect(clean=True, name=f"nul-{kind}")
        if kind == "publish":
            c.send(publish_packet(b"t/\x00", b"x", qos=0))
        elif kind == "subscribe":
            c.send(subscribe_packet(1, [(b"t/\x00", 0)]))
        else:
            c.send(packet(0xA2, (1).to_bytes(2, "big") + field(b"t/\x00")))
        c.expect_close()


@test
@covers("MQTT-1.5.3-3", "MQTT-4.7.3-4")
def utf8_bom_not_stripped(ctx):
    """0xEF 0xBB 0xBF is interpreted as U+FEFF and never stripped from strings."""
    sub, _ = ctx.connect(clean=True, name="bom-sub")
    suffix = ctx.unique("bom")
    bom_topic = "\ufeff" + suffix
    plain_topic = suffix
    # exact BOM topic matches
    ctx.subscribe_ok(sub, bom_topic, qos=0)
    # plain topic (without BOM) must not match the BOM topic
    sub2, _ = ctx.connect(clean=True, name="bom-sub2")
    ctx.subscribe_ok(sub2, plain_topic, qos=0)
    pub, _ = ctx.connect(clean=True, name="bom-pub")
    pub.send(publish_packet(bom_topic, b"with-bom", qos=0))
    got = parse_publish(sub.expect_packet(first=0x30))
    check_eq(got["topic"], bom_topic.encode("utf-8"), "BOM must be preserved in topic")
    check_eq(got["payload"], b"with-bom", "payload")
    sub2.expect_silence(0.3)
