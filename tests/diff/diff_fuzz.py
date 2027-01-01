#!/usr/bin/env python3
"""Random differential fuzzing against Mosquitto 2.1.2.

Generates seeded random MQTT 3.1.1 scripts (multi-client flows, mutated
connected-state frames, mutated CONNECT bodies), sends identical bytes to
Mosquitto and ./tio, and compares every client's raw response bytes / EOF.
Any divergence fails with a saved scenario JSON and a `--repro` command.

Usage:
    python3 tests/diff/diff_fuzz.py [--bin ./tio] [--cases 40] [--seed 1]
                                    [--mode all|flow|mutate|connect]
    python3 tests/diff/diff_fuzz.py --repro /tmp/tio-diff-fuzz-fail-*.json
"""
import argparse
import json
import os
import random
import socket
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from diff_broker import Broker, free_ports, field, pkt, read_available, PINGREQ, DISCONNECT  # noqa: E402


# ---- script generation ------------------------------------------------------

def enc_rem(n):
    out = b""
    while True:
        b = n % 128
        n //= 128
        if n:
            out += bytes([b | 128])
        else:
            return out + bytes([b])


def mk(kind, body):
    return bytes([kind]) + enc_rem(len(body)) + body


def connect_bytes(cid, clean=True, keepalive=0, flags_extra=0, extra=b""):
    flags = (0x02 if clean else 0) | flags_extra
    body = field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + field(cid) + extra
    return mk(0x10, body)


def send_step(i, frame, read=None, idle=0.03):
    st = {"op": "send", "i": i, "bytes": frame.hex(), "idle": idle}
    if read is not None:
        st["read"] = read
    return st


def gen_flow(rng, prefix):
    steps = []
    ncli = rng.randint(2, 3)
    root = prefix.encode()
    rtopic = root + b"/rt"
    # Give a will to at most one client and never select that client for SUBSCRIBE:
    # this avoids the non-normative "will delivered to dying self-subscribed connection"
    # timing difference (Mosquitto emits before close, tio closes then queues).
    will_idx = rng.choice([None, 0, 1])
    for i in range(ncli):
        cid = root + ("-f%d" % i).encode()
        clean = rng.choice([True, True, False])
        flags = 0
        extra = b""
        if i == will_idx:
            flags |= 0x04 | (rng.choice([0, 1, 2]) << 3) | (0x20 if rng.random() < 0.4 else 0)
            will_topic = rng.choice([root + b"/w/x", root + b"/a/b", rtopic])
            extra += field(will_topic) + field(b"will")
        steps.append(send_step(i, connect_bytes(cid, clean=clean, flags_extra=flags, extra=extra), read=[i]))

    topics = [root + b"/a", root + b"/a/b", root + b"/a/b/c", rtopic,
              root + b"/x/y", b"/" + root + b"/a", root + b"/"]
    filters = [root + b"/#", root + b"/+", root + b"/a/b", root + b"/a/#",
               root + b"/+/+", root + b"/a/b/c", root + b"/r/#", rtopic, root + b"/x/+",
               b"/" + root + b"/#"]
    subscribed = set()
    active = set(range(ncli))
    for _ in range(rng.randint(6, 12)):
        if not active:
            break
        i = rng.choice(sorted(active))
        r = rng.random()
        if r < 0.25:
            candidates = [j for j in sorted(active) if j != will_idx]
            if not candidates:
                candidates = sorted(active)
            i = rng.choice(candidates)
            filt = rng.choice(filters)
            if rng.random() < 0.06:
                filt = rng.choice([b"a/#/b", b"a+", b""])
            qos = rng.choice([0, 1, 2])
            pkid = rng.randint(1, 20)
            frame = mk(0x82, pkid.to_bytes(2, "big") + field(filt) + bytes([qos]))
            steps.append(send_step(i, frame, read=[i]))
            subscribed.add(i)
        elif r < 0.55:
            topic = rng.choice(topics)
            payload = rng.choice([b"", b"x", b"hello",
                                  bytes(rng.randrange(65, 91) for _ in range(rng.randint(1, 8)))])
            qos = rng.choice([0, 1, 1, 2])
            retain = rng.random() < 0.3
            if retain:
                topic = rtopic  # single retained topic per case keeps replay order unambiguous
            kind = 0x30 | (qos << 1) | (1 if retain else 0)
            body = field(topic)
            pkid = None
            if qos > 0:
                pkid = rng.randint(1, 20)
                body += pkid.to_bytes(2, "big")
            body += payload
            frame = mk(kind, body)
            targets = sorted({i} | subscribed)
            steps.append(send_step(i, frame, read=targets))
            if qos == 2 and rng.random() < 0.7:
                rel = mk(0x62, pkid.to_bytes(2, "big"))
                steps.append(send_step(i, rel, read=sorted({i} | subscribed)))
            if qos == 2 and rng.random() < 0.2:
                steps.append(send_step(i, frame, read=sorted({i} | subscribed)))
        elif r < 0.67:
            kind = rng.choice([0x40, 0x50, 0x60, 0x70])
            # PUBREL requires flags 0x2 (0x62) to be valid; include both valid and invalid flags
            if kind == 0x60 and rng.random() < 0.7:
                kind = 0x62
            pkid = rng.randint(0, 25)
            frame = mk(kind, pkid.to_bytes(2, "big")) if kind != 0x62 else bytes([0x62, 0x02]) + pkid.to_bytes(2, "big")
            steps.append(send_step(i, frame, read=sorted({i} | subscribed)))
        elif r < 0.75:
            steps.append(send_step(i, PINGREQ, read=[i]))
        elif r < 0.83:
            filt = rng.choice(filters)
            pkid = rng.randint(1, 20)
            frame = mk(0xA2, pkid.to_bytes(2, "big") + field(filt))
            steps.append(send_step(i, frame, read=[i]))
        elif r < 0.92:
            steps.append({"op": "close", "i": i, "disconnect": True})
            subscribed.discard(i)
            active.discard(i)
        else:
            steps.append({"op": "close", "i": i, "disconnect": False})
            subscribed.discard(i)
            active.discard(i)
    for i in sorted(active):
        steps.append({"op": "close", "i": i, "disconnect": True})
    return steps


VALID_FRAMES = [
    mk(0x82, b"\x00\x01" + field(b"a/#") + b"\x00"),
    mk(0x82, b"\x00\x02" + field(b"a/b") + b"\x02"),
    mk(0x82, b"\x00\x03" + field(b"#") + b"\x01"),
    mk(0xA2, b"\x00\x01" + field(b"a/#")),
    mk(0x30, field(b"a/b") + b"hello"),
    mk(0x31, field(b"a/b") + b"retain"),
    mk(0x32, field(b"a/b") + b"\x00\x05" + b"q1"),
    mk(0x34, field(b"a/b") + b"\x00\x07" + b"q2"),
    bytes([0x40, 0x02, 0x00, 0x05]),
    bytes([0x50, 0x02, 0x00, 0x07]),
    bytes([0x62, 0x02, 0x00, 0x07]),
    bytes([0x70, 0x02, 0x00, 0x07]),
    PINGREQ,
    DISCONNECT,
    bytes([0x00, 0x00]),  # reserved type 0
    bytes([0xF0, 0x00]),  # reserved type 15
    bytes([0x30, 0x02, 0x00, 0x05]),  # publish truncated body
    bytes([0x30, 0xFF, 0xFF, 0xFF, 0xFF, 0x01]),  # 5-byte remaining length
]


def gen_mutate(rng):
    steps = [send_step(0, connect_bytes(b"mut0", clean=True), read=[0], idle=0.05)]
    for _ in range(rng.randint(1, 4)):
        base = bytearray(rng.choice(VALID_FRAMES))
        op = rng.random()
        if op < 0.35 and len(base) > 0:
            for _ in range(rng.randint(1, 3)):
                pos = rng.randrange(len(base))
                base[pos] ^= 1 << rng.randrange(8)
        elif op < 0.55 and len(base) > 1:
            base = base[:rng.randrange(1, len(base))]
        elif op < 0.75:
            base.extend(bytes(rng.randrange(256) for _ in range(rng.randint(1, 6))))
        else:
            pos = rng.randrange(len(base) + 1)
            base[pos:pos] = bytes([rng.randrange(256)])
        steps.append(send_step(0, bytes(base), read=[0], idle=0.07))
    steps.append(send_step(0, PINGREQ, read=[0], idle=0.07))
    steps.append({"op": "close", "i": 0, "disconnect": False})
    return steps


def gen_connect(rng):
    cid = rng.choice([b"", b"c", b"connect-1", b"\xff", b"a\x00b", b"a" * 20])
    flags = rng.randrange(256)
    keepalive = rng.choice([0, 1, 30, 65535])
    body = bytearray(field(b"MQTT") + bytes([4, flags]) + keepalive.to_bytes(2, "big") + field(cid))
    if rng.random() < 0.7:
        body.extend(bytes(rng.randrange(256) for _ in range(rng.randint(0, 10))))
    steps = [send_step(0, mk(0x10, bytes(body)), read=[0], idle=0.07),
             {"op": "close", "i": 0, "disconnect": False}]
    return steps


# ---- executor & comparator --------------------------------------------------

def execute(port, steps):
    socks = {}
    eofs = {}
    seen = set()
    out = []
    try:
        for step in steps:
            if step["op"] == "send":
                i = step["i"]
                frame = bytes.fromhex(step["bytes"])
                if i not in socks:
                    if i in seen:
                        out.append({"op": "send", "i": i, "skipped": "no-socket"})
                        break
                    s = socket.create_connection(("127.0.0.1", port), timeout=2.0)
                    s.settimeout(2.0)
                    socks[i] = s
                    eofs[i] = False
                    seen.add(i)
                if eofs.get(i):
                    out.append({"op": "send", "i": i, "skipped": "eof"})
                    break
                try:
                    socks[i].sendall(frame)
                except OSError:
                    pass
                targets = step.get("read")
                if targets is None:
                    targets = sorted(socks.keys())
                idle = step.get("idle", 0.03)
                snap = {}
                for j in sorted(socks):
                    if j not in targets:
                        continue
                    if eofs.get(j):
                        snap[str(j)] = ["", True]
                        continue
                    data, eof = read_available(socks[j], idle=idle, total=0.35)
                    if eof:
                        eofs[j] = True
                    snap[str(j)] = [data.hex(), eof]
                out.append({"op": "send", "i": i, "out": snap})
            elif step["op"] == "close":
                i = step["i"]
                s = socks.pop(i, None)
                if s is not None:
                    if step.get("disconnect") and not eofs.get(i):
                        try:
                            s.sendall(DISCONNECT)
                            time.sleep(0.005)
                        except OSError:
                            pass
                    try:
                        s.close()
                    except OSError:
                        pass
                eofs.pop(i, None)
                snap = {}
                for j in sorted(socks):
                    if eofs.get(j):
                        snap[str(j)] = ["", True]
                        continue
                    data, eof = read_available(socks[j], idle=0.05, total=0.4)
                    if eof:
                        eofs[j] = True
                    snap[str(j)] = [data.hex(), eof]
                out.append({"op": "close", "i": i, "happy": bool(step.get("disconnect")), "out": snap})
                time.sleep(0.01)
        out.append({"op": "end"})
    finally:
        for s in socks.values():
            try:
                s.close()
            except OSError:
                pass
    return out


def split_frames(hexstr):
    b = bytes.fromhex(hexstr)
    i = 0
    out = []
    while i < len(b):
        start = i
        kind = b[i]
        i += 1
        mult = 1
        rem = 0
        while True:
            if i >= len(b):
                return None
            x = b[i]
            i += 1
            rem += (x & 127) * mult
            if not (x & 128):
                break
            mult *= 128
            if mult > 128 ** 4:
                return None
        if i + rem > len(b):
            return None
        i += rem
        out.append((kind & 0xF0, b[start:i].hex()))
    return out


def publish_key(fhex):
    b = bytes.fromhex(fhex)
    if len(b) < 2 or (b[0] & 0xF0) != 0x30:
        return None
    i = 1
    mult = 1
    rem = 0
    while True:
        if i >= len(b):
            return None
        x = b[i]
        i += 1
        rem += (x & 127) * mult
        if not (x & 128):
            break
        mult *= 128
        if mult > 128 ** 4:
            return None
    if i + rem > len(b) or rem < 2:
        return None
    body = b[i:i + rem]
    tl = int.from_bytes(body[:2], "big")
    if 2 + tl > len(body):
        return None
    topic = body[2:2 + tl]
    qos = (b[0] >> 1) & 3
    rest = body[2 + tl:]
    if qos > 0:
        if len(rest) < 2:
            return None
        rest = rest[2:]
    return (topic, rest)


def publish_sig_no_pid(fhex):
    """Signature of a PUBLISH frame ignoring packet id (overlapping copies may get different
    legal packet id assignments); keeps flags/topic/payload."""
    b = bytes.fromhex(fhex)
    i = 1
    mult = 1
    rem = 0
    while True:
        if i >= len(b):
            return fhex
        x = b[i]
        i += 1
        rem += (x & 127) * mult
        if not (x & 128):
            break
        mult *= 128
        if mult > 128 ** 4:
            return fhex
    if i + rem > len(b) or rem < 2:
        return fhex
    body = b[i:i + rem]
    tl = int.from_bytes(body[:2], "big")
    if 2 + tl > len(body):
        return fhex
    topic = body[2:2 + tl]
    qos = (b[0] >> 1) & 3
    rest = body[2 + tl:]
    if qos > 0:
        if len(rest) < 2:
            return fhex
        rest = rest[2:]
    return f"{b[0]:02x}:{topic.hex()}:{rest.hex()}"


def canonical_publishes(frames):
    """Runs of adjacent PUBLISH copies of the same (topic, payload) from overlapping
    subscriptions may legally appear in either order and with swapped packet ids; compare
    such a run as a sorted multiset of (flags, topic, payload) ignoring pid. All other
    PUBLISH frames keep exact order and bytes."""
    out = []
    run = []
    run_key = None

    def flush():
        if not run:
            return
        if len(run) == 1:
            out.append(("raw", run[0]))
        else:
            out.append(("copies", tuple(sorted(publish_sig_no_pid(f) for f in run))))

    for t, f in frames:
        if t != 0x30:
            flush()
            run = []
            run_key = None
            out.append(("ctrl", t, f))
            continue
        key = publish_key(f)
        if key is not None and key == run_key:
            run.append(f)
        else:
            flush()
            run = [f]
            run_key = key
    flush()
    return out


def order_only_equal(a, b):
    """True when transcripts differ only in:
    - interleaving of PUBLISH frames vs control frames, or
    - ordering of adjacent copies of the same PUBLISH message (overlapping subscriptions);
    relative order of distinct PUBLISH messages and of control frames is still compared."""
    if a.get("op") != b.get("op") or a.get("i") != b.get("i"):
        return False
    if a.get("op") == "close" and a.get("happy") != b.get("happy"):
        return False
    oa = a.get("out", {})
    ob = b.get("out", {})
    if sorted(oa.keys()) != sorted(ob.keys()):
        return False
    for k in oa:
        ha, ea = oa[k]
        hb, eb = ob[k]
        if ea != eb:
            return False
        if ha == hb:
            continue
        fa = split_frames(ha)
        fb = split_frames(hb)
        if fa is None or fb is None:
            return False
        pa = canonical_publishes([x for x in fa if x[0] == 0x30])
        pb = canonical_publishes([x for x in fb if x[0] == 0x30])
        ca = [x for x in fa if x[0] != 0x30]
        cb = [x for x in fb if x[0] != 0x30]
        if pa == pb and ca == cb:
            continue
        return False
    return True


def known_connect_deviation(idx, a, b):
    """Documented validation-order difference: a CONNECT that is both malformed/truncated
    and has an empty client id with clean=0 makes Mosquitto reply CONNACK 0x02 (identifier
    rejected) before noticing the truncated fields, while tio rejects the malformed packet
    by closing. Both close afterwards; tio is stricter (no session created)."""
    if idx != 0 or not isinstance(a, dict) or not isinstance(b, dict):
        return False
    if a.get("op") != "send" or b.get("op") != "send" or a.get("i") != 0 or b.get("i") != 0:
        return False
    oa = a.get("out", {})
    ob = b.get("out", {})
    return oa.get("0") == ["20020002", True] and ob.get("0") == ["", True]


def first_diff(mosq_out, tio_out, mode):
    order_only = 0
    known = 0
    for idx in range(max(len(mosq_out), len(tio_out))):
        a = mosq_out[idx] if idx < len(mosq_out) else None
        b = tio_out[idx] if idx < len(tio_out) else None
        if a == b:
            continue
        if a is not None and b is not None and order_only_equal(a, b):
            order_only += 1
            continue
        if mode == "connect" and known_connect_deviation(idx, a, b):
            known += 1
            continue
        return idx, a, b, order_only, known
    return None, None, None, order_only, known


def run_one(ports, step_sets, repro_path=None, mode="flow"):
    p_mosq, p_tio = ports
    mosq_out = execute(p_mosq, step_sets)
    tio_out = execute(p_tio, step_sets)
    idx, a, b, order_only, known = first_diff(mosq_out, tio_out, mode)
    if idx is None:
        return True, None, order_only, known
    if repro_path:
        with open(repro_path, "w") as f:
            json.dump({"steps": step_sets, "mosquitto": mosq_out, "tio": tio_out}, f, indent=1)
    return False, (idx, a, b), order_only, known


# ---- main -------------------------------------------------------------------

def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--mosquitto", default="/opt/homebrew/sbin/mosquitto")
    ap.add_argument("--cases", type=int, default=40)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--mode", default="all", choices=["all", "flow", "mutate", "connect"])
    ap.add_argument("--keep-going", action="store_true")
    ap.add_argument("--max-diffs", type=int, default=5)
    ap.add_argument("--repro", default="")
    args = ap.parse_args()

    mosq = args.mosquitto if os.path.exists(args.mosquitto) else None
    if mosq is None:
        import shutil
        mosq = shutil.which("mosquitto")
    if not mosq:
        print("SKIP: mosquitto binary not found")
        return 2
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2

    if args.repro:
        data = json.load(open(args.repro))
        steps = data["steps"]
        p_mosq, p_tio = free_ports(2)
        mosq_b = Broker("mosquitto", [mosq, "-p", str(p_mosq)])
        tio_b = Broker("tio", [os.path.abspath(args.bin)], env={"PORT": str(p_tio)})
        try:
            mosq_b.start(p_mosq)
            tio_b.start(p_tio)
            a = execute(p_mosq, steps)
            b = execute(p_tio, steps)
            for i in range(max(len(a), len(b))):
                x = a[i] if i < len(a) else None
                y = b[i] if i < len(b) else None
                mark = "  " if x == y else "!!"
                print(f"{mark} step {i}: {steps[i] if i < len(steps) else None}")
                if x != y:
                    print(f"   mosquitto: {x}")
                    print(f"   tio      : {y}")
            return 0 if a == b else 1
        finally:
            mosq_b.stop()
            tio_b.stop()

    p_mosq, p_tio = free_ports(2)
    mosq_b = Broker("mosquitto", [mosq, "-p", str(p_mosq)])
    tio_b = Broker("tio", [os.path.abspath(args.bin)], env={"PORT": str(p_tio)})
    cases = 0
    diffs = 0
    order_only_total = 0
    known_total = 0
    try:
        mosq_b.start(p_mosq)
        tio_b.start(p_tio)
        modes = ["flow", "mutate", "connect"] if args.mode == "all" else [args.mode]
        per_mode = args.cases
        for mode in modes:
            for case in range(per_mode):
                mode_id = {"flow": 1, "mutate": 2, "connect": 3}[mode]
                rng = random.Random((args.seed * 1000003) ^ (mode_id * 9176) ^ (case * 7919))
                if mode == "flow":
                    steps = gen_flow(rng, f"ff{args.seed}_{case}")
                elif mode == "mutate":
                    steps = gen_mutate(rng)
                else:
                    steps = gen_connect(rng)
                cases += 1
                repro_path = f"/tmp/tio-diff-fuzz-fail-{mode}-{args.seed}-{case}.json"
                ok, diff, oo, kn = run_one((p_mosq, p_tio), steps, repro_path, mode)
                order_only_total += oo
                known_total += kn
                if not ok:
                    diffs += 1
                    idx, a, b = diff
                    print(f"DIFF mode={mode} seed={args.seed} case={case} step={idx}")
                    print(f"  step: {steps[idx] if idx < len(steps) else None}")
                    print(f"  mosquitto: {a}")
                    print(f"  tio      : {b}")
                    print(f"  saved: {repro_path}")
                    if not args.keep_going or diffs >= args.max_diffs:
                        break
            if diffs and (not args.keep_going or diffs >= args.max_diffs):
                break
    finally:
        mosq_b.stop()
        tio_b.stop()
    print(f"diff-fuzz: {cases} cases, {diffs} divergence(s), {order_only_total} order-only step(s), "
          f"{known_total} known connect-validation step(s), seed={args.seed}")
    return 1 if diffs else 0


if __name__ == "__main__":
    sys.exit(main())
