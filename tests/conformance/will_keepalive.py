import time

from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, connect_packet, connect_raw, connect_flags, connect_payload,
    publish_packet, puback, pubrec, pubcomp, pingreq, disconnect,
    parse_publish, parse_connack, clear_retained,
)


def _ack_will(sub, p):
    if p["qos"] == 1:
        sub.send(puback(p["pid"]))
    elif p["qos"] == 2:
        sub.send(pubrec(p["pid"]))
        sub.expect_packet(first=0x62, body=p["pid"].to_bytes(2, "big"))
        sub.send(pubcomp(p["pid"]))


@test
@covers("MQTT-3.1.2-8", "MQTT-3.1.2-16", "MQTT-3.1.2-10", "MQTT-3.3.1-9")
def will_published_on_abnormal_close(ctx):
    """Will is published (non-retained when Will Retain=0) when connection closes abnormally."""
    obs, _ = ctx.connect(clean=True, name="willobs")
    wtopic = ctx.unique("will")
    grant = ctx.subscribe_ok(obs, wtopic, qos=1)
    c, _ = ctx.connect(clean=True, name="willcli", will_topic=wtopic,
                       will_msg=b"bye", will_qos=1, will_retain=False)
    c.close()  # no DISCONNECT
    p = parse_publish(obs.expect_packet(timeout=2.0))
    check_eq(p["topic"], wtopic.encode(), "will topic")
    check_eq(p["payload"], b"bye", "will payload")
    check_eq(p["retain"], False, "Will Retain=0 => non-retained")
    check_eq(p["qos"], min(1, grant), "will delivered at min(will QoS, granted)")
    _ack_will(obs, p)
    obs.expect_silence(0.35)


@test
@covers("MQTT-3.14.4-3", "MQTT-3.1.2-8", "MQTT-3.1.2-10")
def will_discarded_on_disconnect(ctx):
    """Receiving DISCONNECT discards the Will without publishing it."""
    obs, _ = ctx.connect(clean=True, name="disobs")
    wtopic = ctx.unique("diswill")
    ctx.subscribe_ok(obs, wtopic, qos=0)
    c, _ = ctx.connect(clean=True, name="discli", will_topic=wtopic,
                       will_msg=b"should-not", will_qos=0)
    c.send(disconnect())
    c.close()
    obs.expect_silence(0.5)


@test
@covers("MQTT-3.1.2-12")
def will_not_published_when_will_flag_zero(ctx):
    """When Will Flag is 0, no Will Message is published when the connection ends."""
    obs, _ = ctx.connect(clean=True, name="nowillobs")
    c, _ = ctx.connect(clean=True, name="nowill")
    c.close()
    obs.expect_silence(0.35)


@test
@covers("MQTT-3.1.2-17", "MQTT-3.3.1-6", "MQTT-3.3.1-8")
def will_retain_stored_as_retained(ctx):
    """Will Retain=1 publishes the Will as a retained message."""
    wtopic = ctx.unique("willret")
    c, _ = ctx.connect(clean=True, name="willretcli", will_topic=wtopic,
                       will_msg=b"retained-will", will_qos=1, will_retain=True)
    c.close()
    # give broker time to process abnormal close and publish will
    time.sleep(0.2)
    sub, _ = ctx.connect(clean=True, name="willretsub")
    ctx.subscribe_ok(sub, wtopic, qos=0)
    p = parse_publish(sub.expect_packet(first=0x31, timeout=1.5))
    check_eq(p["topic"], wtopic.encode(), "retained will topic")
    check_eq(p["payload"], b"retained-will", "retained will payload")
    check_eq(p["retain"], True, "RETAIN=1 on retained will delivery")
    cleaner, _ = ctx.connect(clean=True, name="willretclear")
    clear_retained(cleaner, [wtopic])


@test
@covers("MQTT-3.1.2-9", "MQTT-3.1.2-8", "MQTT-3.1.2-14")
def will_qos2_empty_payload_allowed(ctx):
    """Will QoS 2 is allowed and a zero-length Will Message field is valid."""
    obs, _ = ctx.connect(clean=True, name="wq2obs")
    wtopic = ctx.unique("wq2")
    grant = ctx.subscribe_ok(obs, wtopic, qos=2)
    c, _ = ctx.connect(clean=True, name="wq2cli", will_topic=wtopic,
                       will_msg=b"", will_qos=2, will_retain=False)
    c.close()
    p = parse_publish(obs.expect_packet(timeout=2.0))
    check_eq(p["topic"], wtopic.encode(), "will topic")
    check_eq(p["payload"], b"", "empty will payload")
    check_eq(p["qos"], min(2, grant), "will QoS min(2, granted)")
    _ack_will(obs, p)


@test
@covers("MQTT-3.1.2-8", "MQTT-4.8.0-1")
def will_triggered_on_protocol_error(ctx):
    """Protocol violation closes the connection and publishes the Will."""
    obs, _ = ctx.connect(clean=True, name="werrobs")
    wtopic = ctx.unique("werr")
    ctx.subscribe_ok(obs, wtopic, qos=0)
    c, _ = ctx.connect(clean=True, name="werrcli", will_topic=wtopic,
                       will_msg=b"protocol-error", will_qos=0)
    c.send(b"\x00\x00")  # reserved packet type
    c.expect_close()
    p = parse_publish(obs.expect_packet(timeout=2.0))
    check_eq(p["payload"], b"protocol-error", "will published on protocol error")


@test
@covers("MQTT-3.1.4-2", "MQTT-3.1.2-8")
def will_triggered_on_takeover(ctx):
    """Taking over a client id disconnects old connection and publishes its Will."""
    obs, _ = ctx.connect(clean=True, name="tkaobs")
    wtopic = ctx.unique("tka")
    ctx.subscribe_ok(obs, wtopic, qos=0)
    cid = ctx.unique("tkacid").encode()
    c1, sp = ctx.connect(client_id=cid, clean=False, name="tka1", will_topic=wtopic,
                         will_msg=b"taken-over", will_qos=0)
    c2, sp2 = ctx.connect(client_id=cid, clean=False, name="tka2")
    check_eq(sp2, 1, "session resumed after takeover")
    c1.expect_close(timeout=1.5)
    p = parse_publish(obs.expect_packet(timeout=2.0))
    check_eq(p["payload"], b"taken-over", "old connection's will published")


@test
@covers("MQTT-3.1.2-24", "MQTT-3.1.2-8", "MQTT-3.1.2-16")
def keepalive_timeout_disconnects_and_publishes_will(ctx):
    """No Control Packet within 1.5x Keep Alive disconnects and publishes Will."""
    obs, _ = ctx.connect(clean=True, name="kaobs")
    wtopic = ctx.unique("kawill")
    ctx.subscribe_ok(obs, wtopic, qos=0)
    c, _ = ctx.connect(clean=True, name="kacli", keepalive=1, will_topic=wtopic,
                       will_msg=b"timed-out", will_qos=0)
    t0 = time.time()
    c.expect_close(timeout=4.0)
    elapsed = time.time() - t0
    check(elapsed >= 1.2, "must not disconnect before 1.5x keepalive",
          expected=">=1.2s", actual=f"{elapsed:.2f}s")
    check(elapsed <= 3.8, "must disconnect around 1.5x keepalive",
          expected="<=3.8s", actual=f"{elapsed:.2f}s")
    p = parse_publish(obs.expect_packet(timeout=1.5))
    check_eq(p["payload"], b"timed-out", "will published on keepalive timeout")


@test
@covers("MQTT-3.1.2-24")
def keepalive_activity_prevents_disconnect(ctx):
    """Any Control Packet from the client resets the keepalive timer."""
    c, _ = ctx.connect(clean=True, name="kaact", keepalive=1)
    for _ in range(4):
        time.sleep(0.7)
        c.send(pingreq())
        c.expect_packet(first=0xD0, body=b"")
    # still alive after > 1.5s periods
    c.send(pingreq())
    c.expect_packet(first=0xD0, body=b"")


@test
@covers("MQTT-3.1.2-24")
def keepalive_zero_disables_timeout(ctx):
    """Keep Alive 0 means the server does not disconnect on keepalive timeout."""
    c, _ = ctx.connect(clean=True, name="kazero", keepalive=0)
    time.sleep(1.8)
    c.send(pingreq())
    c.expect_packet(first=0xD0, body=b"")


@test
@covers("MQTT-4.7.1-1", "MQTT-3.1.4-1", "MQTT-3.1.3-10")
def will_topic_wildcard_rejected(ctx):
    """Will Topic is a Topic Name and must not contain wildcards."""
    for wt in ("a/+/b", "a/#", "#"):
        raw = connect_packet(ctx.unique("wt").encode(), clean=True, will_topic=wt,
                             will_msg=b"x")
        c = ctx.client("wtbad")
        c.send(raw)
        c.expect_close()
