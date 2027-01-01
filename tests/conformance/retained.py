from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, publish_packet, puback, pubrec, pubrel, pubcomp,
    disconnect, do_publish, parse_publish, clear_retained,
)


def _ack_outbound(sub, p):
    if p["qos"] == 1:
        sub.send(puback(p["pid"]))
    elif p["qos"] == 2:
        sub.send(pubrec(p["pid"]))
        sub.expect_packet(first=0x62, body=p["pid"].to_bytes(2, "big"))
        sub.send(pubcomp(p["pid"]))


@test
@covers("MQTT-3.3.1-5", "MQTT-3.3.1-6", "MQTT-3.3.1-8", "MQTT-3.3.2-3")
def retained_stored_with_qos_and_sent_on_subscribe(ctx):
    """Retained messages store topic/QoS/payload and are sent with RETAIN=1 on subscribe."""
    base = ctx.unique("retq")
    pub, _ = ctx.connect(clean=True, name="retqpub")
    topics = []
    for q in (0, 1, 2):
        t = f"{base}/q{q}"
        topics.append(t)
        do_publish(pub, t, f"ret-{q}".encode(), qos=q, pid=20 + q, retain=True)
    sub, _ = ctx.connect(clean=True, name="retqsub")
    grant = ctx.subscribe_ok(sub, base + "/+", qos=2)
    got = {}
    for _ in range(3):
        p = parse_publish(sub.recv_packet(timeout=1.5))
        got[p["topic"]] = p
        check_eq(p["retain"], True, "retained replay must set RETAIN=1")
        check_eq(p["qos"], min(int(p["topic"].rsplit(b"q", 1)[1]), grant),
                 "retained QoS = min(stored, granted)")
        _ack_outbound(sub, p)
    check_eq(set(got.keys()), {t.encode() for t in topics}, "all retained topics delivered")
    for q in (0, 1, 2):
        t = f"{base}/q{q}".encode()
        check_eq(got[t]["payload"], f"ret-{q}".encode(), "retained payload")
    sub.expect_silence(0.25)
    clear_retained(pub, topics)


@test
@covers("MQTT-3.3.1-6", "MQTT-3.8.4-6", "MQTT-3.3.5-1")
def retained_delivery_respects_minimum_qos(ctx):
    """Retained QoS on subscription delivery is min(stored QoS, maximum granted QoS)."""
    topic = ctx.unique("retmin")
    pub, _ = ctx.connect(clean=True, name="retminpub")
    do_publish(pub, topic, b"stored-q2", qos=2, pid=7, retain=True)
    # QoS0 subscriber gets QoS0 retain=1 without packet id
    sub0, _ = ctx.connect(clean=True, name="retmin0")
    code0 = ctx.subscribe_ok(sub0, topic, qos=0)
    check_eq(code0, 0, "requested QoS0 grant")
    p0 = parse_publish(sub0.expect_packet(first=0x31))
    check_eq(p0["retain"], True, "retained flag")
    check_eq(p0["qos"], 0, "min(2,0)=0")
    check_eq(p0["pid"], None, "QoS0 no pid")
    check_eq(p0["payload"], b"stored-q2", "payload")
    # QoS2 subscriber gets QoS2 when granted 2 (full handshake)
    sub2, _ = ctx.connect(clean=True, name="retmin2")
    grant2 = ctx.subscribe_ok(sub2, topic, qos=2)
    if grant2 == 2:
        p2 = parse_publish(sub2.expect_packet(first=0x35))
        check_eq(p2["retain"], True, "retained flag")
        check_eq(p2["qos"], 2, "min(2,2)=2")
        check(p2["pid"] not in (None, 0), "pid nonzero")
        _ack_outbound(sub2, p2)
    else:
        p2 = parse_publish(sub2.expect_packet(timeout=1.5))
        check_eq(p2["retain"], True, "retained flag")
        check_eq(p2["qos"], grant2, "min(2, granted)")
    clear_retained(pub, [topic])


@test
@covers("MQTT-3.3.1-6", "MQTT-3.3.1-5")
def retained_last_message_wins(ctx):
    """Only the last retained message on a topic is delivered to a new subscriber."""
    topic = ctx.unique("retonly")
    pub, _ = ctx.connect(clean=True, name="retonlypub")
    do_publish(pub, topic, b"old", qos=0, retain=True)
    do_publish(pub, topic, b"new", qos=0, retain=True)
    sub, _ = ctx.connect(clean=True, name="retonlysub")
    ctx.subscribe_ok(sub, topic, qos=0)
    p = parse_publish(sub.expect_packet(first=0x31))
    check_eq(p["payload"], b"new", "last retained message wins")
    check_eq(p["retain"], True, "retain flag")
    sub.expect_silence(0.3)
    clear_retained(pub, [topic])


@test
@covers("MQTT-3.3.1-10", "MQTT-3.3.1-11", "MQTT-3.3.1-9", "MQTT-3.3.1-6")
def retained_empty_payload_clears_and_forwards_live(ctx):
    """Zero-byte retained PUBLISH is forwarded live with RETAIN=0 and clears retained."""
    topic = ctx.unique("retclear")
    live, _ = ctx.connect(clean=True, name="retlive")
    ctx.subscribe_ok(live, topic, qos=0)
    pub, _ = ctx.connect(clean=True, name="retclearpub")
    do_publish(pub, topic, b"old", qos=0, retain=True)
    p_live = parse_publish(live.expect_packet(first=0x30))
    check_eq(p_live["payload"], b"old", "live retained publish payload")
    check_eq(p_live["retain"], False, "live delivery RETAIN=0")
    # clear with zero-byte payload
    do_publish(pub, topic, b"", qos=0, retain=True)
    p_clear = parse_publish(live.expect_packet(first=0x30))
    check_eq(p_clear["payload"], b"", "empty retained message still forwarded live")
    check_eq(p_clear["retain"], False, "live forwarding RETAIN=0")
    live.expect_silence(0.2)
    # future subscriber must not receive any retained message
    sub, _ = ctx.connect(clean=True, name="retclearsub")
    ctx.subscribe_ok(sub, topic, qos=0)
    sub.expect_silence(0.4)


@test
@covers("MQTT-3.3.1-11", "MQTT-3.3.1-6")
def retained_zero_payload_not_stored(ctx):
    """A zero-byte retained message is never stored."""
    topic = ctx.unique("retzero")
    pub, _ = ctx.connect(clean=True, name="retzeropub")
    do_publish(pub, topic, b"", qos=1, pid=4, retain=True)
    sub, _ = ctx.connect(clean=True, name="retzerosub")
    ctx.subscribe_ok(sub, topic, qos=1)
    sub.expect_silence(0.4)


@test
@covers("MQTT-3.3.1-12", "MQTT-3.3.1-9", "MQTT-3.3.1-5")
def retained_retain0_does_not_store_or_replace(ctx):
    """RETAIN=0 PUBLISH neither stores a new retained message nor replaces existing."""
    topic = ctx.unique("retr0")
    live, _ = ctx.connect(clean=True, name="retr0live")
    ctx.subscribe_ok(live, topic, qos=0)
    pub, _ = ctx.connect(clean=True, name="retr0pub")
    do_publish(pub, topic, b"keep", qos=0, retain=True)
    p1 = parse_publish(live.expect_packet(first=0x30))
    check_eq(p1["retain"], False, "live publish retain cleared")
    do_publish(pub, topic, b"live-only", qos=0, retain=False)
    p2 = parse_publish(live.expect_packet(first=0x30))
    check_eq(p2["payload"], b"live-only", "live message delivered")
    check_eq(p2["retain"], False, "retain=0 delivered with RETAIN=0")
    # new subscriber still gets the earlier retained message
    sub, _ = ctx.connect(clean=True, name="retr0sub")
    ctx.subscribe_ok(sub, topic, qos=0)
    p3 = parse_publish(sub.expect_packet(first=0x31))
    check_eq(p3["payload"], b"keep", "retain=0 must not replace stored retained")
    check_eq(p3["retain"], True, "retained flag")
    clear_retained(pub, [topic])


@test
@covers("MQTT-3.3.1-7")
def retained_qos0_replaces_previous_retained(ctx):
    """QoS0 RETAIN=1 discards the previous retained message; new QoS0 may be stored or discarded."""
    topic = ctx.unique("retq0rep")
    pub, _ = ctx.connect(clean=True, name="retq0repub")
    do_publish(pub, topic, b"old-qos1", qos=1, pid=2, retain=True)
    do_publish(pub, topic, b"new-qos0", qos=0, retain=True)
    sub, _ = ctx.connect(clean=True, name="retq0resub")
    ctx.subscribe_ok(sub, topic, qos=0)
    pkt = sub.try_recv(0.5)
    if pkt is not None:
        p = parse_publish(pkt)
        check_eq(p["payload"], b"new-qos0", "old retained must be discarded on QoS0 retain")
        check_eq(p["retain"], True, "retain flag")
        check_eq(p["qos"], 0, "stored new QoS0")
    # None (discarded) is also permitted by MQTT-3.3.1-7 MAY choice.
    clear_retained(pub, [topic])


@test
@covers("MQTT-3.1.2.7", "MQTT-3.3.1-6", "MQTT-3.3.1-8")
def retained_survives_session_end(ctx):
    """Retained messages are not part of Session state and survive session end."""
    topic = ctx.unique("retsess")
    pub, _ = ctx.connect(clean=True, name="retsesspub")
    do_publish(pub, topic, b"persist", qos=1, pid=1, retain=True)
    pub.send(disconnect())
    pub.close()
    sub, _ = ctx.connect(clean=True, name="retsesssub")
    ctx.subscribe_ok(sub, topic, qos=1)
    p = parse_publish(sub.expect_packet(first=0x33))
    check_eq(p["payload"], b"persist", "retained survives session end")
    check_eq(p["retain"], True, "retain flag")
    check_eq(p["qos"], 1, "stored QoS1 delivered")
    cleaner, _ = ctx.connect(clean=True, name="retsessclear")
    clear_retained(cleaner, [topic])


@test
@covers("MQTT-3.8.4-3", "MQTT-3.3.1-6", "MQTT-3.3.1-8")
def retained_resent_on_identical_resubscribe(ctx):
    """Re-subscribing an identical filter re-sends matching retained messages."""
    topic = ctx.unique("retresub")
    pub, _ = ctx.connect(clean=True, name="retresubpub")
    do_publish(pub, topic, b"again-ret", qos=0, retain=True)
    sub, _ = ctx.connect(clean=True, name="retresub")
    ctx.subscribe_ok(sub, topic, qos=0, pid=1)
    p1 = parse_publish(sub.expect_packet(first=0x31))
    check_eq(p1["payload"], b"again-ret", "first retained delivery")
    ctx.subscribe_ok(sub, topic, qos=0, pid=2)
    p2 = parse_publish(sub.expect_packet(first=0x31))
    check_eq(p2["payload"], b"again-ret", "retained re-sent on re-subscribe")
    check_eq(p2["retain"], True, "retain flag")
    clear_retained(pub, [topic])


@test
@covers("MQTT-3.3.1-6", "MQTT-3.3.2-3")
def retained_wildcard_subscription_matching(ctx):
    """Wildcard subscription delivers retained messages matching the filter."""
    base = ctx.unique("retwild")
    t1, t2 = base + "/a/one", base + "/b/two"
    pub, _ = ctx.connect(clean=True, name="retwildpub")
    do_publish(pub, t1, b"one", qos=0, retain=True)
    do_publish(pub, t2, b"two", qos=0, retain=True)
    sub, _ = ctx.connect(clean=True, name="retwildsub")
    ctx.subscribe_ok(sub, base + "/#", qos=0)
    got = {}
    for _ in range(2):
        p = parse_publish(sub.expect_packet(first=0x31))
        got[p["topic"]] = (p["payload"], p["retain"])
    check_eq(got.get(t1.encode()), (b"one", True), "retained t1")
    check_eq(got.get(t2.encode()), (b"two", True), "retained t2")
    sub.expect_silence(0.25)
    clear_retained(pub, [t1, t2])
