from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, publish_packet, subscribe_packet, unsubscribe_packet,
    parse_publish, parse_suback,
)


@test
@covers("MQTT-3.3.2-3", "MQTT-4.7.1-2", "MQTT-4.7.1-3")
def topics_wildcard_matching_matrix(ctx):
    """Wildcard matching follows + single-level and # multi-level rules."""
    base = ctx.unique("match")
    cases = [
        (base, [base], [base + "/x", base + "/x/y"]),
        (base + "/+", [base + "/x", base + "/"], [base, base + "/x/y"]),
        (base + "/#", [base, base + "/x", base + "/x/y", base + "/"],
         [base + "x", base + "x/y"]),
        (base + "/+/c", [base + "/x/c", base + "//c"],
         [base + "/c", base + "/x/y/c"]),
    ]
    for idx, (filt, matches, nonmatches) in enumerate(cases):
        sub, _ = ctx.connect(clean=True, name=f"wsub{idx}")
        ctx.subscribe_ok(sub, filt, qos=0)
        pub, _ = ctx.connect(clean=True, name=f"wpub{idx}")
        all_topics = matches + nonmatches
        for t in all_topics:
            pub.send(packet(0x30, field(t) + b"p"))
        expected = [t.encode() for t in matches]
        received = []
        while len(received) < len(expected):
            p = parse_publish(sub.expect_packet(first=0x30, timeout=1.0))
            received.append(p["topic"])
        sub.expect_silence(0.25)
        check_eq(sorted(received), sorted(expected),
                 f"wildcard match set for filter {filt}")


@test
@covers("MQTT-4.7.2-1")
def topics_dollar_prefix_not_matched_by_wildcard(ctx):
    """Filters starting with wildcard do not match $-prefixed topic names."""
    stem = ctx.unique("dollar")
    dollar_topic = "$ct" + stem[stem.index("/"):]  # starts with '$', unique levels
    ctx_hash, _ = ctx.connect(clean=True, name="dhash")
    ctx.subscribe_ok(ctx_hash, "#", qos=0)
    ctx_plus, _ = ctx.connect(clean=True, name="dplus")
    ctx.subscribe_ok(ctx_plus, "+/+/+", qos=0)
    # drain any retained messages already present in a shared broker
    for s in (ctx_hash, ctx_plus):
        while s.try_recv(0.1) is not None:
            pass
    exact, _ = ctx.connect(clean=True, name="dexact")
    ctx.subscribe_ok(exact, dollar_topic, qos=0)
    explicit, _ = ctx.connect(clean=True, name="dexplicit")
    ctx.subscribe_ok(explicit, "$ct/+/+", qos=0)
    pub, _ = ctx.connect(clean=True, name="dpub")
    pub.send(packet(0x30, field(dollar_topic) + b"dollar"))
    got_exact = parse_publish(exact.expect_packet(first=0x30))
    check_eq(got_exact["topic"], dollar_topic.encode(), "exact $ topic matches")
    check_eq(got_exact["payload"], b"dollar", "payload")
    got_explicit = parse_publish(explicit.expect_packet(first=0x30))
    check_eq(got_explicit["payload"], b"dollar", "explicit $ filter matches")
    ctx_hash.expect_silence(0.3)
    ctx_plus.expect_silence(0.3)


@test
@covers("MQTT-4.7.3-4")
def topics_no_normalization_matching(ctx):
    """Server does not normalize or case-fold topic names/filters when matching."""
    base = ctx.unique("norm")
    composed = base + "/caf\u00e9"
    decomposed = base + "/cafe\u0301"
    upper = base + "/A"
    lower = base + "/a"
    sub1, _ = ctx.connect(clean=True, name="nsub1")
    ctx.subscribe_ok(sub1, composed, qos=0)
    sub2, _ = ctx.connect(clean=True, name="nsub2")
    ctx.subscribe_ok(sub2, upper, qos=0)
    pub, _ = ctx.connect(clean=True, name="npub")
    pub.send(packet(0x30, field(composed) + b"composed"))
    p = parse_publish(sub1.expect_packet(first=0x30))
    check_eq(p["topic"], composed.encode("utf-8"), "exact composed match")
    # decomposed must not match composed-only subscription
    pub.send(packet(0x30, field(decomposed) + b"decomposed"))
    sub1.expect_silence(0.3)
    # case-sensitive: lower must not match upper-only subscription
    pub.send(packet(0x30, field(lower) + b"lower"))
    sub2.expect_silence(0.3)
    pub.send(packet(0x30, field(upper) + b"upper"))
    p2 = parse_publish(sub2.expect_packet(first=0x30))
    check_eq(p2["payload"], b"upper", "exact uppercase match")


@test
@covers("MQTT-4.7.3-3")
def topics_max_utf8_length_65535(ctx):
    """Topic names/filters up to 65535 UTF-8 bytes are accepted."""
    prefix = b"ct/maxlen-"
    topic = prefix + b"x" * (65535 - len(prefix))
    check_eq(len(topic), 65535, "topic byte length")
    sub, _ = ctx.connect(clean=True, name="maxsub")
    codes = ctx.subscribe(sub, [(topic, 0)])
    check_eq(len(codes), 1, "one code")
    check(codes[0] in (0, 1, 2), "valid filter not failed",
          expected="00|01|02", actual=f"{codes[0]:02x}")
    pub, _ = ctx.connect(clean=True, name="maxpub")
    pub.send(publish_packet(topic, b"max", qos=0))
    p = parse_publish(sub.expect_packet(first=0x30, timeout=3.0))
    check_eq(p["topic"], topic, "65535-byte topic preserved")
    check_eq(p["payload"], b"max", "payload")


@test
@covers("MQTT-4.6.0-5", "MQTT-4.6.0-6", "MQTT-4.5.0-1")
def topics_ordered_delivery_per_client(ctx):
    """By default topics are ordered: delivery preserves publisher order per topic/QoS."""
    base = ctx.unique("order")
    t0, t1 = base + "/q0", base + "/q1"
    sub0, _ = ctx.connect(clean=True, name="osub0")
    ctx.subscribe_ok(sub0, t0, qos=0)
    sub1, _ = ctx.connect(clean=True, name="osub1")
    grant = ctx.subscribe_ok(sub1, t1, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0; cannot verify QoS1 order")
    pub, _ = ctx.connect(clean=True, name="opub")
    for i in range(10):
        pub.send(packet(0x30, field(t0) + f"q0-{i}".encode()))
    for i in range(5):
        pub.send(packet(0x32, field(t1) + (i + 1).to_bytes(2, "big") + f"q1-{i}".encode()))
    for i in range(5):
        pub.expect_packet(first=0x40, body=(i + 1).to_bytes(2, "big"))
    got0 = []
    for _ in range(10):
        p = parse_publish(sub0.expect_packet(first=0x30))
        got0.append(p["payload"])
    check_eq(got0, [f"q0-{i}".encode() for i in range(10)], "QoS0 delivery order")
    got1 = []
    for _ in range(5):
        p = parse_publish(sub1.expect_packet(first=0x32))
        got1.append(p["payload"])
        sub1.send(packet(0x40, p["pid"].to_bytes(2, "big")))
    check_eq(got1, [f"q1-{i}".encode() for i in range(5)], "QoS1 delivery order")


@test
@covers("MQTT-4.7.3-1", "MQTT-4.8.0-1")
def topics_empty_unsubscribe_filter_rejected(ctx):
    """An empty Topic Filter in UNSUBSCRIBE is invalid -> close."""
    c, _ = ctx.connect(clean=True, name="emptyun")
    c.send(unsubscribe_packet(1, [b""]))
    c.expect_close()
