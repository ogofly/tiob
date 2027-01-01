import time

from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, publish_packet, puback, pubrec, pubrel, pubcomp,
    disconnect, do_publish, parse_publish,
)


def _go_offline(c):
    c.send(disconnect())
    c.close()
    time.sleep(0.08)


def _ack_outbound(sub, p):
    if p["qos"] == 1:
        sub.send(puback(p["pid"]))
    elif p["qos"] == 2:
        sub.send(pubrec(p["pid"]))
        sub.expect_packet(first=0x62, body=p["pid"].to_bytes(2, "big"))
        sub.send(pubcomp(p["pid"]))


@test
@covers("MQTT-3.1.2-4", "MQTT-3.2.2-2", "MQTT-3.2.2-3", "MQTT-3.1.4-3",
        "MQTT-4.1.0-1", "MQTT-4.1.0-2")
def session_clean0_resume_preserves_subscription(ctx):
    """clean=0 creates/stores a session and resumes subscriptions with sp=1."""
    cid = ctx.unique("sess").encode()
    topic = ctx.unique("sesst")
    c1, sp1 = ctx.connect(client_id=cid, clean=False, name="s1")
    check_eq(sp1, 0, "new session has Session Present 0")
    ctx.subscribe_ok(c1, topic, qos=0)
    _go_offline(c1)
    c2, sp2 = ctx.connect(client_id=cid, clean=False, name="s2")
    check_eq(sp2, 1, "stored session has Session Present 1")
    pub, _ = ctx.connect(clean=True, name="sesspub")
    pub.send(packet(0x30, field(topic) + b"after-resume"))
    p = parse_publish(c2.expect_packet(first=0x30))
    check_eq(p["payload"], b"after-resume", "subscription restored from session")


@test
@covers("MQTT-3.1.2-6", "MQTT-3.2.2-1", "MQTT-3.2.2-3", "MQTT-3.1.4-3")
def session_clean1_discards_previous_session(ctx):
    """clean=1 discards any previous session and does not reuse its state."""
    cid = ctx.unique("sc1").encode()
    topic = ctx.unique("sc1t")
    c1, sp = ctx.connect(client_id=cid, clean=False, name="c1")
    check_eq(sp, 0, "initial sp=0")
    ctx.subscribe_ok(c1, topic, qos=0)
    _go_offline(c1)
    c2, sp = ctx.connect(client_id=cid, clean=True, name="c2")
    check_eq(sp, 0, "clean=1 must set Session Present 0")
    pub, _ = ctx.connect(clean=True, name="sc1pub")
    pub.send(packet(0x30, field(topic) + b"must-not-arrive"))
    c2.expect_silence(0.35)
    _go_offline(c2)
    c3, sp = ctx.connect(client_id=cid, clean=False, name="c3")
    check_eq(sp, 0, "clean=1 session must not be stored for later resume")


@test
@covers("MQTT-3.1.2-5", "MQTT-4.5.0-1", "MQTT-4.1.0-1", "MQTT-4.6.0-1")
def session_offline_queue_qos1_qos2(ctx):
    """clean=0 offline session stores QoS1/2 messages and delivers them in order."""
    cid = ctx.unique("soff").encode()
    topic = ctx.unique("sofft")
    c1, sp = ctx.connect(client_id=cid, clean=False, name="so1")
    grant = ctx.subscribe_ok(c1, topic, qos=2)
    if grant == 0:
        raise SkipTest("broker granted QoS0; no offline QoS1/2 queueing")
    _go_offline(c1)
    pub, _ = ctx.connect(clean=True, name="soffp")
    pub.send(packet(0x30, field(topic) + b"q0-drop"))  # QoS0 not stored offline
    do_publish(pub, topic, b"q1", qos=1, pid=10)
    do_publish(pub, topic, b"q2", qos=2, pid=11)
    c2, sp = ctx.connect(client_id=cid, clean=False, name="so2")
    check_eq(sp, 1, "stored session resumed")
    expected = [(b"q1", min(1, grant)), (b"q2", min(2, grant))]
    for payload, qos in expected:
        p = parse_publish(c2.expect_packet(timeout=1.5))
        check_eq(p["payload"], payload, "offline queue order/payload")
        check_eq(p["qos"], qos, "offline delivery QoS = min(published, granted)")
        _ack_outbound(c2, p)
    c2.expect_silence(0.35)


@test
@covers("MQTT-3.1.4-2", "MQTT-3.1.2-4", "MQTT-3.1.3-2")
def session_takeover_clean0_preserves_state(ctx):
    """Same client id clean=0 takeover disconnects old client and resumes session."""
    cid = ctx.unique("stk").encode()
    topic = ctx.unique("stkt")
    c1, sp = ctx.connect(client_id=cid, clean=False, name="stk1")
    check_eq(sp, 0, "new sp=0")
    ctx.subscribe_ok(c1, topic, qos=0)
    c2, sp = ctx.connect(client_id=cid, clean=False, name="stk2")
    check_eq(sp, 1, "takeover resumes stored session")
    c1.expect_close(timeout=1.5)
    pub, _ = ctx.connect(clean=True, name="stkp")
    pub.send(packet(0x30, field(topic) + b"to-new"))
    p = parse_publish(c2.expect_packet(first=0x30))
    check_eq(p["payload"], b"to-new", "subscription preserved across takeover")


@test
@covers("MQTT-3.1.4-2", "MQTT-3.1.2-6", "MQTT-3.2.2-1")
def session_takeover_clean1_discards_state(ctx):
    """Same client id clean=1 takeover disconnects old and discards its session."""
    cid = ctx.unique("stk1").encode()
    topic = ctx.unique("stk1t")
    c1, sp = ctx.connect(client_id=cid, clean=False, name="stkc1")
    ctx.subscribe_ok(c1, topic, qos=0)
    c2, sp = ctx.connect(client_id=cid, clean=True, name="stkc2")
    check_eq(sp, 0, "clean=1 takeover sp=0")
    c1.expect_close(timeout=1.5)
    pub, _ = ctx.connect(clean=True, name="stk1p")
    pub.send(packet(0x30, field(topic) + b"old-sub-gone"))
    c2.expect_silence(0.35)
    _go_offline(c2)
    c3, sp = ctx.connect(client_id=cid, clean=False, name="stkc3")
    check_eq(sp, 0, "clean=1 takeover not stored as persistent")


@test
@covers("MQTT-3.1.3-2", "MQTT-4.1.0-1")
def session_client_ids_identify_distinct_state(ctx):
    """Session state is keyed by exact client id; different ids are independent."""
    base = ctx.unique("scid")
    cid1, cid2 = (base + "A").encode(), (base + "a").encode()
    topic = ctx.unique("scidt")
    c1, sp = ctx.connect(client_id=cid1, clean=False, name="scid1")
    ctx.subscribe_ok(c1, topic, qos=0)
    c2, sp = ctx.connect(client_id=cid2, clean=False, name="scid2")
    pub, _ = ctx.connect(clean=True, name="scidp")
    pub.send(packet(0x30, field(topic) + b"only-a"))
    p = parse_publish(c1.expect_packet(first=0x30))
    check_eq(p["payload"], b"only-a", "subscribed client receives")
    c2.expect_silence(0.35)
