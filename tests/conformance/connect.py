from peer import (
    CheckError, ConnClosed, check, check_eq, test, covers,
    connect_packet, connect_raw, connect_flags, connect_payload, field,
    publish_packet, packet, pingreq, parse_connack, parse_publish,
)


def _rejected_connect(ctx, raw, allow_connack_codes=None, require_no_connack=False):
    """Send a bad CONNECT and check rejection: close, optionally after a non-zero CONNACK."""
    c = ctx.client("badconn")
    c.send(raw)
    try:
        pkt = c.try_recv(1.2)
    except ConnClosed:
        return
    if pkt is None:
        raise CheckError("broker neither answered nor closed after bad CONNECT",
                         expected="<close> or CONNACK", actual="<timeout>")
    if require_no_connack:
        raise CheckError("bad CONNECT must be closed without CONNACK",
                         expected="<connection closed, no packet>",
                         actual=pkt.raw.hex())
    if pkt.first != 0x20:
        raise CheckError("unexpected response to rejected CONNECT",
                         expected="<close> or CONNACK first=0x20",
                         actual=pkt.raw.hex())
    if len(pkt.body) != 2:
        raise CheckError("CONNACK body length must be 2",
                         expected="20 02 xx xx", actual=pkt.raw.hex())
    sp, rc = pkt.body[0], pkt.body[1]
    check_eq(sp, 0, "non-zero CONNACK return code requires Session Present 0")
    check(rc != 0, "rejected CONNECT must not return 0x00",
          expected="non-zero return code", actual=pkt.raw.hex())
    if allow_connack_codes is not None:
        check(rc in allow_connack_codes,
              f"CONNACK return code should be one of {allow_connack_codes}",
              expected=",".join(f"{x:02x}" for x in allow_connack_codes),
              actual=pkt.raw.hex())
    c.expect_close()


@test
@covers("MQTT-3.1.4-4", "MQTT-3.2.0-1", "MQTT-3.1.3-3")
def connect_minimal_accepted(ctx):
    """Valid CONNECT gets CONNACK rc=0 sp=0 as the first server packet."""
    cid = ctx.unique("min")
    c = ctx.client("min")
    c.send(connect_packet(cid, clean=True))
    pkt = c.expect_packet(first=0x20)
    sp, rc = parse_connack(pkt)
    check_eq(sp, 0, "clean=1 Session Present must be 0")
    check_eq(rc, 0, "CONNACK rc=0")
    c.send(pingreq())
    c.expect_packet(first=0xD0, body=b"")


@test
@covers("MQTT-3.1.3-5", "MQTT-3.1.4-4")
def connect_allowed_client_id_lengths(ctx):
    """1..23 byte alphanumeric client ids must be accepted."""
    for cid in (b"a", b"Z" * 23, b"0123456789abcdefghijklmno"):
        c = ctx.client("cidlen")
        c.send(connect_packet(cid, clean=True))
        sp, rc = parse_connack(c.expect_packet(first=0x20))
        check_eq(rc, 0, f"CONNACK rc for length {len(cid)}")
        check_eq(sp, 0, "session present for clean=1")


@test
@covers("MQTT-3.1.2-2", "MQTT-3.2.2-4", "MQTT-3.2.2-5")
def connect_unsupported_protocol_level(ctx):
    """Unsupported protocol level -> CONNACK 0x01 with sp=0, then close."""
    for level in (0, 0x7F, 0xFF):
        raw = connect_raw(connect_flags(clean=True), connect_payload(ctx.unique("lvl")),
                          level=level)
        _rejected_connect(ctx, raw, allow_connack_codes={0x01})


@test
@covers("MQTT-3.1.2-1")
def connect_wrong_protocol_name(ctx):
    """Incorrect protocol name must not be processed as MQTT 3.1.1 success."""
    for name in (b"MQTX", b"MQIsdp", b"MQT"):
        raw = connect_raw(connect_flags(clean=True), connect_payload(ctx.unique("pn")),
                          protocol_name=name, level=4)
        _rejected_connect(ctx, raw)


@test
@covers("MQTT-2.2.2-1", "MQTT-2.2.2-2", "MQTT-3.1.4-1", "MQTT-3.2.2-6")
def connect_bad_fixed_header_flags(ctx):
    """CONNECT fixed header flags must be 0000; malformed CONNECT closes without CONNACK."""
    for first in (0x11, 0x12, 0x18, 0x1F):
        raw = connect_packet(ctx.unique("fh"), clean=True)
        raw = bytes([first]) + raw[1:]
        _rejected_connect(ctx, raw, require_no_connack=True)


@test
@covers("MQTT-3.1.2-3", "MQTT-3.1.4-1", "MQTT-3.2.2-6")
def connect_reserved_flag_must_be_zero(ctx):
    """Reserved CONNECT flag bit 0 set -> disconnect without CONNACK."""
    raw = connect_raw(connect_flags(clean=True, reserved=0x01),
                      connect_payload(ctx.unique("res")))
    _rejected_connect(ctx, raw, require_no_connack=True)


@test
@covers("MQTT-3.1.0-2", "MQTT-4.8.0-1")
def connect_second_connect_is_protocol_violation(ctx):
    """A second CONNECT on an established connection disconnects the client."""
    c, _ = ctx.connect(clean=True, name="twoconn")
    c.send(connect_packet(ctx.unique("again"), clean=True))
    c.expect_close()


@test
@covers("MQTT-3.1.0-1", "MQTT-4.8.0-1")
def connect_first_packet_must_be_connect(ctx):
    """First packet other than CONNECT -> connection closed."""
    packets = [
        pingreq(),
        packet(0x40, b"\x00\x01"),
        publish_packet(ctx.unique("early"), b"x", qos=0),
        packet(0xA2, b"\x00\x01" + field(ctx.unique("uf"))),
    ]
    for idx, raw in enumerate(packets):
        c = ctx.client(f"early{idx}")
        c.send(raw)
        c.expect_close()


@test
@covers("MQTT-3.1.3-3", "MQTT-3.1.4-1", "MQTT-3.1.2-9", "MQTT-3.2.2-6")
def connect_malformed_payload_closes_no_connack(ctx):
    """Truncated/malformed CONNECT payload is closed without CONNACK."""
    cases = [
        # remaining length 0 (no protocol name at all)
        packet(0x10, b""),
        # valid header, no client id payload
        connect_raw(connect_flags(clean=True), b""),
        # client id length points past payload
        connect_raw(connect_flags(clean=True), b"\x00\x05ab"),
        # will flag set but no will topic/message
        connect_raw(connect_flags(clean=True, will=True),
                    field(ctx.unique("wcid").encode())),
        # will flag + topic but missing will message
        connect_raw(connect_flags(clean=True, will=True),
                    field(ctx.unique("wcid2").encode()) + field(b"wt")),
        # truncated protocol name/header
        packet(0x10, b"\x00\x04MQ"),
    ]
    for raw in cases:
        _rejected_connect(ctx, raw, require_no_connack=True)


@test
@covers("MQTT-3.1.2-11", "MQTT-3.1.2-13", "MQTT-3.1.2-14", "MQTT-3.1.2-15",
        "MQTT-3.1.2-9", "MQTT-3.1.4-1")
def connect_will_flags_validation(ctx):
    """Will flag/QoS/retain consistency and required will fields."""
    cid = ctx.unique("wv").encode()
    # will flag=0 but Will QoS bits nonzero (bits 3/4)
    for qos_bits in (0x08, 0x10, 0x18):
        _rejected_connect(ctx, connect_raw(connect_flags(clean=True, reserved=qos_bits),
                                           connect_payload(cid)), require_no_connack=True)
    # will flag=0 but will retain=1 (bit 5)
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True, reserved=0x20),
                                       connect_payload(cid)), require_no_connack=True)
    # will flag=1 with QoS=3
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True, will=True, will_qos=3),
                                       connect_payload(cid, b"wt", b"wm")),
                      require_no_connack=True)
    # will flag=0 but extra will topic/message bytes appended
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True, will=False),
                                       connect_payload(cid, extra=field(b"wt") + field(b"wm"))),
                      require_no_connack=True)


@test
@covers("MQTT-3.1.2-18", "MQTT-3.1.2-19", "MQTT-3.1.2-20", "MQTT-3.1.2-21",
        "MQTT-3.1.2-22", "MQTT-3.1.4-1")
def connect_username_password_validation(ctx):
    """Username/password flag/payload consistency."""
    cid = ctx.unique("auth").encode()
    # valid username only and username+password accepted
    c = ctx.client("user-only")
    c.send(connect_raw(connect_flags(clean=True, username=True),
                       connect_payload(cid, username=b"alice")))
    sp, rc = parse_connack(c.expect_packet(first=0x20))
    check_eq(rc, 0, "username-only CONNECT accepted")
    c = ctx.client("user-pass")
    c.send(connect_raw(connect_flags(clean=True, username=True, password=True),
                       connect_payload(cid, username=b"alice", password=b"secret")))
    sp, rc = parse_connack(c.expect_packet(first=0x20))
    check_eq(rc, 0, "username+password CONNECT accepted")
    # password flag without username flag
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True, password=True),
                                       connect_payload(cid, password=b"p")),
                      require_no_connack=True)
    # username flag set, field missing
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True, username=True),
                                       connect_payload(cid)),
                      require_no_connack=True)
    # password flag set, field missing
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True, username=True, password=True),
                                       connect_payload(cid, username=b"u")),
                      require_no_connack=True)
    # username flag 0 but username bytes present
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True),
                                       connect_payload(cid, username=b"u")),
                      require_no_connack=True)
    # password flag 0 but password bytes present after username
    _rejected_connect(ctx, connect_raw(connect_flags(clean=True, username=True),
                                       connect_payload(cid, username=b"u", password=b"p")),
                      require_no_connack=True)


@test
@covers("MQTT-3.1.3-6", "MQTT-3.1.4-4")
def connect_zero_client_id_clean1_assigns_unique(ctx):
    """Zero-byte client id with clean=1 is allowed and treated as a unique id."""
    c1 = ctx.client("zero1")
    c1.send(connect_packet(b"", clean=True))
    sp, rc = parse_connack(c1.expect_packet(first=0x20))
    check_eq(rc, 0, "zero-id clean=1 accepted")
    check_eq(sp, 0, "clean=1 sp=0")
    c2 = ctx.client("zero2")
    c2.send(connect_packet(b"", clean=True))
    sp, rc = parse_connack(c2.expect_packet(first=0x20))
    check_eq(rc, 0, "second zero-id clean=1 accepted")
    check_eq(sp, 0, "clean=1 sp=0")
    # First connection must still be alive: the generated ids are unique
    c1.send(pingreq())
    c1.expect_packet(first=0xD0, body=b"")
    c2.send(pingreq())
    c2.expect_packet(first=0xD0, body=b"")


@test
@covers("MQTT-3.1.3-8", "MQTT-3.1.3-9", "MQTT-3.2.2-4", "MQTT-3.2.2-5")
def connect_zero_client_id_clean0_rejected(ctx):
    """Zero-byte client id + clean=0 -> CONNACK 0x02, sp=0, then close."""
    raw = connect_packet(b"", clean=False)
    _rejected_connect(ctx, raw, allow_connack_codes={0x02})


@test
@covers("MQTT-3.1.4-5")
def connect_rejected_ignores_trailing_data(ctx):
    """Data sent after a rejected CONNECT must not be processed."""
    obs, _ = ctx.connect(clean=True, name="observer")
    topic = ctx.unique("trail")
    ctx.subscribe_ok(obs, topic, qos=0)
    # rejected by unsupported protocol level (3 with protocol name MQTT)
    c = ctx.client("trailer")
    bad = connect_raw(connect_flags(clean=True), connect_payload(ctx.unique("trailcid")),
                      level=3)
    c.send(bad + publish_packet(topic, b"must-not-pass", qos=0))
    pkt = c.expect_packet(first=0x20)
    sp, rc = parse_connack(pkt)
    check_eq(rc, 0x01, "unsupported protocol level return code")
    c.expect_close()
    obs.expect_silence(0.4)
    # malformed CONNECT then trailing publish also ignored
    c2 = ctx.client("trailer2")
    bad2 = connect_raw(connect_flags(clean=True, reserved=1), connect_payload(ctx.unique("tc2")))
    c2.send(bad2 + publish_packet(topic, b"must-not-pass2", qos=0))
    c2.expect_close()
    obs.expect_silence(0.4)
