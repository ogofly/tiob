import time

from peer import (
    CheckError, SkipTest, check, check_eq, test, covers,
    packet, field, publish_packet, puback, disconnect, do_publish, parse_publish,
)


def _qos1_sub(ctx, name, cid=None, clean=False):
    sub, sp = ctx.connect(client_id=cid, clean=clean, name=name)
    return sub, sp


@test
@covers("MQTT-4.3.2-1", "MQTT-2.3.1-4", "MQTT-3.3.1-3", "MQTT-2.3.1-6")
def qos1_outbound_new_publish_uses_unused_pid(ctx):
    """New outbound QoS1 PUBLISH: DUP=0, unique nonzero packet ids, echoes PUBACK."""
    sub, _ = _qos1_sub(ctx, "q1o", clean=True)
    topic = ctx.unique("q1o")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    pub, _ = ctx.connect(clean=True, name="q1op")
    do_publish(pub, topic, b"one", qos=1, pid=10)
    do_publish(pub, topic, b"two", qos=1, pid=11)
    p1 = parse_publish(sub.expect_packet(first=0x32))
    p2 = parse_publish(sub.expect_packet(first=0x32))
    for p in (p1, p2):
        check_eq(p["qos"], 1, "outbound QoS1")
        check_eq(p["dup"], False, "new PUBLISH must have DUP=0")
        check(p["pid"] not in (None, 0), "packet id must be nonzero")
    check(p1["pid"] != p2["pid"], "unacked publications must use unused packet ids",
          expected="distinct pids", actual=f"{p1['pid']},{p2['pid']}")
    check_eq(p1["payload"], b"one", "order/payload 1")
    check_eq(p2["payload"], b"two", "order/payload 2")
    sub.send(puback(p1["pid"]))
    sub.send(puback(p2["pid"]))
    sub.expect_silence(0.25)


@test
@covers("MQTT-4.3.2-1", "MQTT-4.4.0-1")
def qos1_acked_inflight_not_retransmitted(ctx):
    """A QoS1 message is no longer unacknowledged after its PUBACK."""
    cid = ctx.unique("q1ack").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q1ack")
    topic = ctx.unique("q1ack")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    pub, _ = ctx.connect(clean=True, name="q1ackp")
    do_publish(pub, topic, b"acked", qos=1, pid=2)
    p = parse_publish(sub.expect_packet(first=0x32))
    sub.send(puback(p["pid"]))
    time.sleep(0.05)
    sub.close()
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="q1ack2")
    check_eq(sp, 1, "persistent session resumed")
    sub2.expect_silence(0.5)


@test
@covers("MQTT-4.4.0-1", "MQTT-3.3.1-1", "MQTT-2.3.1-4", "MQTT-3.3.1-3")
def qos1_reconnect_resends_dup_same_pid(ctx):
    """clean=0 reconnect resends unacknowledged QoS1 PUBLISH with DUP=1, same pid."""
    cid = ctx.unique("q1res").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q1res")
    topic = ctx.unique("q1res")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    pub, _ = ctx.connect(clean=True, name="q1resp")
    do_publish(pub, topic, b"unacked", qos=1, pid=3)
    p1 = parse_publish(sub.expect_packet(first=0x32))
    pid = p1["pid"]
    sub.close()
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="q1res2")
    check_eq(sp, 1, "persistent session resumed")
    p2 = parse_publish(sub2.expect_packet(first=0x3A))
    check_eq(p2["pid"], pid, "resent with original packet id")
    check_eq(p2["dup"], True, "resent with DUP=1")
    check_eq(p2["payload"], b"unacked", "payload")
    sub2.send(puback(pid))
    sub2.expect_silence(0.25)


@test
@covers("MQTT-4.6.0-1", "MQTT-4.4.0-1", "MQTT-3.3.1-1")
def qos1_retransmits_in_original_order(ctx):
    """Unacknowledged QoS1 PUBLISH packets are resent in original order."""
    cid = ctx.unique("q1ord").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q1ord")
    topic = ctx.unique("q1ord")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    pub, _ = ctx.connect(clean=True, name="q1ordp")
    do_publish(pub, topic, b"A", qos=1, pid=1)
    do_publish(pub, topic, b"B", qos=1, pid=2)
    p1 = parse_publish(sub.expect_packet(first=0x32))
    p2 = parse_publish(sub.expect_packet(first=0x32))
    check_eq((p1["payload"], p2["payload"]), (b"A", b"B"), "initial order")
    sub.close()
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="q1ord2")
    check_eq(sp, 1, "session resumed")
    q1 = parse_publish(sub2.expect_packet(first=0x3A))
    q2 = parse_publish(sub2.expect_packet(first=0x3A))
    check_eq((q1["payload"], q2["payload"]), (b"A", b"B"), "retransmission order")
    check_eq((q1["pid"], q2["pid"]), (p1["pid"], p2["pid"]), "original packet ids")
    check(q1["dup"] and q2["dup"], "DUP=1 on retransmission")


@test
@covers("MQTT-4.3.2-2", "MQTT-2.3.1-6")
def qos1_inbound_puback_and_duplicate_pid_new(ctx):
    """Receiver PUBACK echoes pid and after PUBACK same pid is a new publication."""
    sub, _ = ctx.connect(clean=True, name="q1in")
    topic = ctx.unique("q1in")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    pub, _ = ctx.connect(clean=True, name="q1inp")
    pub.send(publish_packet(topic, b"m1", qos=1, pid=77))
    pub.expect_packet(first=0x40, body=(77).to_bytes(2, "big"))
    g1 = parse_publish(sub.expect_packet(first=0x32))
    sub.send(puback(g1["pid"]))
    # Same packet id after PUBACK with DUP=1 still a new publication per 4.3.2-2
    pub.send(publish_packet(topic, b"m2", qos=1, dup=True, pid=77))
    pub.expect_packet(first=0x40, body=(77).to_bytes(2, "big"))
    g2 = parse_publish(sub.expect_packet(first=0x32))
    check_eq(g1["payload"], b"m1", "first delivery")
    check_eq(g2["payload"], b"m2", "second delivery")
    sub.send(puback(g2["pid"]))


@test
@covers("MQTT-3.1.2-5", "MQTT-4.5.0-1", "MQTT-4.1.0-1", "MQTT-4.6.0-1")
def qos1_offline_queue_on_reconnect(ctx):
    """clean=0 session stores QoS1 messages while offline and delivers in order."""
    cid = ctx.unique("q1off").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q1off")
    topic = ctx.unique("q1off")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    sub.send(disconnect())
    sub.close()
    time.sleep(0.05)
    pub, _ = ctx.connect(clean=True, name="q1offp")
    for i in range(3):
        do_publish(pub, topic, f"off{i}".encode(), qos=1, pid=10 + i)
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="q1off2")
    check_eq(sp, 1, "stored session resumed")
    for i in range(3):
        p = parse_publish(sub2.expect_packet(timeout=1.5))
        check_eq(p["qos"], 1, "queued message QoS1")
        check_eq(p["payload"], f"off{i}".encode(), f"queued order {i}")
        check(p["pid"] not in (None, 0), "broker-assigned pid nonzero")
        sub2.send(puback(p["pid"]))
    sub2.expect_silence(0.25)


@test
@covers("MQTT-3.1.2-5")
def qos1_offline_qos0_not_stored(ctx):
    """A session offline does not store QoS0 publications for later delivery."""
    cid = ctx.unique("q0off").encode()
    sub, _ = ctx.connect(client_id=cid, clean=False, name="q0off")
    topic = ctx.unique("q0off")
    grant = ctx.subscribe_ok(sub, topic, qos=1)
    if grant < 1:
        raise SkipTest("broker granted QoS 0")
    sub.send(disconnect())
    sub.close()
    time.sleep(0.05)
    pub, _ = ctx.connect(clean=True, name="q0offp")
    pub.send(packet(0x30, field(topic) + b"dropme"))
    do_publish(pub, topic, b"keepme", qos=1, pid=8)
    sub2, sp = ctx.connect(client_id=cid, clean=False, name="q0off2")
    check_eq(sp, 1, "stored session resumed")
    p = parse_publish(sub2.expect_packet(timeout=1.5))
    check_eq(p["payload"], b"keepme", "only QoS1 message stored offline")
    if p["qos"] == 1:
        sub2.send(puback(p["pid"]))
    sub2.expect_silence(0.3)
