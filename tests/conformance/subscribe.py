from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, subscribe_packet, subscribe_raw, puback, pubrel,
    do_publish, parse_suback, parse_publish,
)


@test
@covers("MQTT-3.8.4-1", "MQTT-3.8.4-2", "MQTT-3.8.4-5", "MQTT-3.9.3-2", "MQTT-2.3.1-7")
def subscribe_single_grants_suback(ctx):
    """SUBSCRIBE gets SUBACK echoing packet id with one allowed return code."""
    for req in (0, 1, 2):
        c, _ = ctx.connect(clean=True, name=f"sub{req}")
        topic = ctx.unique(f"sub{req}")
        pid = 100 + req
        c.send(subscribe_packet(pid, [(topic, req)]))
        pkt = c.expect_packet(first=0x90)
        rpid, codes = parse_suback(pkt)
        check_eq(rpid, pid, "SUBACK packet id must echo SUBSCRIBE")
        check_eq(len(codes), 1, "one return code per filter")
        check(codes[0] in (0, 1, 2, 0x80),
              "SUBACK return code must be 0x00/0x01/0x02/0x80",
              expected="00|01|02|80", actual=hexs_byte(codes[0]))


def hexs_byte(b):
    return f"{b:02x}"


@test
@covers("MQTT-3.8.4-4", "MQTT-3.9.3-1", "MQTT-3.9.3-2", "MQTT-3.8.4-5")
def subscribe_multiple_filters_single_suback_in_order(ctx):
    """One SUBACK for multiple filters; return codes follow filter order."""
    c, _ = ctx.connect(clean=True, name="multi")
    f0, f1, f2 = ctx.unique("o0"), ctx.unique("o1"), ctx.unique("o2")
    pid = 55
    c.send(subscribe_packet(pid, [(f0, 0), (f1, 1), (f2, 2)]))
    pkt = c.expect_packet(first=0x90)
    rpid, codes = parse_suback(pkt)
    check_eq(rpid, pid, "SUBACK pid")
    check_eq(len(codes), 3, "three return codes in one SUBACK")
    # Filter 0 requested QoS 0 can only be granted 0 (or failed)
    check(codes[0] in (0, 0x80), "first filter code belongs to first filter",
          expected="00 or 80", actual=bytes(codes).hex())
    for code in codes:
        check(code in (0, 1, 2, 0x80), "return code in allowed set",
              expected="00|01|02|80", actual=bytes(codes).hex())
    # No second SUBACK for the same packet
    c.expect_silence(0.2)


@test
@covers("MQTT-3.8.4-3", "MQTT-3.3.1-6")
def subscribe_identical_filter_replaces_subscription(ctx):
    """Re-subscribing identical filter replaces QoS without duplicate delivery."""
    sub, _ = ctx.connect(clean=True, name="replace")
    topic = ctx.unique("replace")
    g1 = ctx.subscribe_ok(sub, topic, qos=0, pid=1)
    check_eq(g1, 0, "QoS0 request granted 0")
    g2 = ctx.subscribe_ok(sub, topic, qos=1, pid=2)
    if g2 == 0:
        raise SkipTest("broker granted QoS0 to repeated QoS1 request")
    pub, _ = ctx.connect(clean=True, name="replacepub")
    do_publish(pub, topic, b"after-replace", qos=1, pid=33)
    got = parse_publish(sub.expect_packet(first=0x32))
    check_eq(got["qos"], g2, "delivered at new granted QoS")
    check_eq(got["payload"], b"after-replace", "payload")
    sub.send(puback(got["pid"]))
    sub.expect_silence(0.25)


@test
@covers("MQTT-3.8.1-1", "MQTT-2.2.2-1", "MQTT-2.2.2-2")
def subscribe_invalid_fixed_flags(ctx):
    """SUBSCRIBE fixed header flags must be 0010; other values close connection."""
    for first in (0x80, 0x81, 0x83, 0x8F, 0x9A):
        c, _ = ctx.connect(clean=True, name=f"subflags{first:02x}")
        c.send(packet(first, b"\x00\x01" + field(ctx.unique("sf")) + b"\x00"))
        c.expect_close()


@test
@covers("MQTT-3.8.3-3", "MQTT-4.8.0-1")
def subscribe_empty_payload_protocol_violation(ctx):
    """SUBSCRIBE with no Topic Filter/QoS pair is a protocol violation -> close."""
    c, _ = ctx.connect(clean=True, name="subempty")
    c.send(subscribe_raw(1, b""))
    c.expect_close()


@test
@covers("MQTT-3-8.3-4", "MQTT-4.8.0-1")
def subscribe_invalid_payload_qos_and_reserved_bits(ctx):
    """SUBSCRIBE payload reserved bits nonzero or QoS=3 is malformed -> close."""
    for qbyte in (0x03, 0x04, 0x07, 0x08, 0x80, 0xFC, 0xFF):
        c, _ = ctx.connect(clean=True, name=f"subq{qbyte:02x}")
        c.send(subscribe_packet(3, [(ctx.unique("sq"), qbyte)]))
        c.expect_close()


@test
@covers("MQTT-2.3.1-1", "MQTT-4.8.0-1")
def subscribe_packet_id_zero_rejected(ctx):
    """SUBSCRIBE with Packet Identifier 0 is malformed -> close."""
    c, _ = ctx.connect(clean=True, name="subpid0")
    c.send(subscribe_packet(0, [(ctx.unique("p0"), 0)]))
    c.expect_close()


@test
@covers("MQTT-4.7.1-2", "MQTT-4.7.1-3", "MQTT-4.7.3-1", "MQTT-4.8.0-1")
def subscribe_invalid_topic_filters_rejected(ctx):
    """Invalid wildcard placement or empty filter on SUBSCRIBE -> close."""
    bad_filters = [
        b"",
        b"a/#/b",
        b"a#",
        b"a/#x",
        b"#/a",
        b"a/b#",
        b"a+",
        b"+a",
        b"a/+b",
        b"a/b+",
    ]
    for idx, filt in enumerate(bad_filters):
        c, _ = ctx.connect(clean=True, name=f"badf{idx}")
        c.send(subscribe_packet(1, [(filt, 0)]))
        c.expect_close()


@test
@covers("MQTT-4.7.1-2", "MQTT-4.7.1-3", "MQTT-4.7.3-1")
def subscribe_valid_wildcard_filters_accepted(ctx):
    """Valid wildcard forms (standalone, last, whole level) are accepted."""
    filters = [b"#", b"a/#", b"a/+/c", b"+", b"a/+", b"/", b"a//b", b"+/+"]
    c, _ = ctx.connect(clean=True, name="validf")
    c.send(subscribe_packet(77, [(f, 0) for f in filters]))
    pkt = c.expect_packet(first=0x90)
    pid, codes = parse_suback(pkt)
    check_eq(pid, 77, "SUBACK pid")
    check_eq(len(codes), len(filters), "code per valid filter")
    for code in codes:
        check(code in (0, 1, 2), "valid filter should not fail",
              expected="00|01|02", actual=bytes(codes).hex())


@test
@covers("MQTT-3.3.5-1", "MQTT-3.8.4-6")
def subscribe_delivery_qos_is_minimum(ctx):
    """Delivery QoS is min(published QoS, maximum QoS granted)."""
    cases = [(0, 1), (0, 2), (1, 2), (2, 2), (2, 1)]
    for idx, (req_sub, pub_qos) in enumerate(cases):
        sub, _ = ctx.connect(clean=True, name=f"minsub{idx}")
        topic = ctx.unique(f"min{idx}")
        grant = ctx.subscribe_ok(sub, topic, qos=req_sub)
        pub, _ = ctx.connect(clean=True, name=f"minpub{idx}")
        do_publish(pub, topic, b"m", qos=pub_qos, pid=10 + idx)
        expected_qos = min(pub_qos, grant)
        pkt = sub.recv_packet(timeout=1.5)
        got = parse_publish(pkt)
        check_eq(got["qos"], expected_qos,
                 f"delivery QoS for sub={req_sub} grant={grant} pub={pub_qos}")
        check_eq(got["payload"], b"m", "payload")
        if got["qos"] == 1:
            sub.send(puback(got["pid"]))
        elif got["qos"] == 2:
            sub.send(packet(0x50, got["pid"].to_bytes(2, "big")))
            sub.expect_packet(first=0x62, body=got["pid"].to_bytes(2, "big"))
            sub.send(packet(0x70, got["pid"].to_bytes(2, "big")))
