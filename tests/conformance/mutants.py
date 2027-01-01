#!/usr/bin/env python3
"""Mutation check: single-point faults in a temp copy must be caught by conformance tests."""
import glob
import json
import os
import shutil
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.abspath(os.path.join(HERE, "..", ".."))
RUNNER = os.path.join(HERE, "run.py")

MUTANTS = [
    {
        "name": "connect_reserved_flag_unchecked",
        "file": "packet.blood",
        "old": "    if (cflags & 1) != 0 {\n        fail ParseError.Malformed\n    }",
        "new": "    if (cflags & 0) != 0 {\n        fail ParseError.Malformed\n    }",
        "test": "connect_reserved_flag_must_be_zero",
        "clauses": ["MQTT-3.1.2-3"],
    },
    {
        "name": "empty_client_id_clean0_wrong_code",
        "file": "broker.blood",
        "old": "queue_connack(mut b, mut s, false, 2)",
        "new": "queue_connack(mut b, mut s, false, 0)",
        "test": "connect_zero_client_id_clean0_rejected",
        "clauses": ["MQTT-3.1.3-8", "MQTT-3.1.3-9"],
    },
    {
        "name": "subscribe_invalid_filter_not_rejected",
        "file": "packet.blood",
        "old": "        if q > 2 || !valid_filter(filter) {",
        "new": "        if q > 2 {",
        "test": "subscribe_invalid_topic_filters_rejected",
        "clauses": ["MQTT-4.7.1-2", "MQTT-4.7.1-3", "MQTT-4.8.0-1"],
    },
    {
        "name": "qos1_no_reconnect_retransmit",
        "file": "broker.blood",
        "old": "priv fn resend_inflight_and_promote(mut b: Broker, mut s: Session, slot: u64, now: u64) {\n    for i in 0..s.inflight.len() {",
        "new": "priv fn resend_inflight_and_promote(mut b: Broker, mut s: Session, slot: u64, now: u64) {\n    for i in 0..0 {",
        "test": "qos1_reconnect_resends_dup_same_pid",
        "clauses": ["MQTT-4.4.0-1", "MQTT-3.3.1-1"],
    },
    {
        "name": "qos2_inbound_duplicate_delivery",
        "file": "broker.blood",
        "old": "                if find_pending_in(s, pkid).is_some() {",
        "new": "                if false {",
        "test": "qos2_inbound_duplicate_publish_not_delivered_twice",
        "clauses": ["MQTT-4.3.3-2"],
    },
    {
        "name": "retained_empty_payload_not_cleared",
        "file": "broker.blood",
        "old": "    if payload.is_empty() {",
        "new": "    if false {",
        "test": "retained_empty_payload_clears_and_forwards_live",
        "clauses": ["MQTT-3.3.1-10", "MQTT-3.3.1-11"],
    },
    {
        "name": "dollar_prefix_wildcard_rule_off",
        "file": "topic.blood",
        "old": '    if ts[0].starts_with("$$") && (fs[0] == "+" || fs[0] == "#") {',
        "new": "    if false {",
        "test": "topics_dollar_prefix_not_matched_by_wildcard",
        "clauses": ["MQTT-4.7.2-1"],
    },
    {
        "name": "connack_wrong_unsupported_protocol_code",
        "file": "broker.blood",
        "old": "                            queue_connack(mut b, mut s, false, 1)",
        "new": "                            queue_connack(mut b, mut s, false, 5)",
        "test": "connect_unsupported_protocol_level",
        "clauses": ["MQTT-3.1.2-2"],
    },
]


def copy_sources(dst):
    for name in glob.glob(os.path.join(ROOT, "*.blood")):
        shutil.copy2(name, dst)
    pkg = os.path.join(ROOT, "package.blood")
    if os.path.exists(pkg) and not os.path.exists(os.path.join(dst, "package.blood")):
        shutil.copy2(pkg, dst)


def build(dirpath):
    p = subprocess.run(["blood", "build"], cwd=dirpath, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError("blood build failed:\n" + p.stdout + p.stderr)
    binary = os.path.join(dirpath, "tio")
    if not os.path.exists(binary):
        raise RuntimeError("blood build produced no tio binary")
    return binary


def main():
    tmp = tempfile.mkdtemp(prefix="tio-mutants-")
    killed = 0
    failures = []
    t0 = time.time()
    try:
        # Baseline sanity: all selected tests must pass on an unmutated build.
        base_dir = os.path.join(tmp, "baseline")
        os.makedirs(base_dir)
        copy_sources(base_dir)
        base_bin = build(base_dir)
        filters = []
        for m in MUTANTS:
            if m["test"] not in filters:
                filters.append(m["test"])
        cmd = [sys.executable, RUNNER, "--bin", base_bin, "--timeout", "20"]
        for f in filters:
            cmd += ["-k", f]
        base = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
        if base.returncode != 0:
            print("baseline tests failed on unmutated build; aborting mutant check")
            print(base.stdout[-4000:])
            print(base.stderr[-2000:])
            return 2
        print(f"baseline ok: {len(filters)} selected tests pass on clean build")

        for idx, m in enumerate(MUTANTS):
            mdir = os.path.join(tmp, f"m{idx}")
            os.makedirs(mdir)
            copy_sources(mdir)
            path = os.path.join(mdir, m["file"])
            with open(path, "r", encoding="utf-8") as f:
                src = f.read()
            count = src.count(m["old"])
            if count != 1:
                failures.append((m["name"], f"mutation target occurs {count} times in {m['file']}"))
                print(f"ERROR {m['name']}: target occurs {count} times")
                continue
            with open(path, "w", encoding="utf-8") as f:
                f.write(src.replace(m["old"], m["new"], 1))
            try:
                binary = build(mdir)
            except Exception as exc:
                failures.append((m["name"], str(exc)))
                print(f"BUILD-FAIL {m['name']}: {exc}")
                continue
            res = subprocess.run(
                [sys.executable, RUNNER, "--bin", binary, "--timeout", "20",
                 "-k", m["test"]],
                cwd=ROOT, capture_output=True, text=True)
            if res.returncode == 1:
                killed += 1
                print(f"KILLED   {m['name']} by {m['test']} ({','.join(m['clauses'])})")
            elif res.returncode == 0:
                failures.append((m["name"],
                                 f"SURVIVED {m['test']} ({','.join(m['clauses'])})"))
                print(f"SURVIVED {m['name']}: {m['test']} did not fail")
            else:
                failures.append((m["name"], f"runner exit {res.returncode}: {res.stderr[-1000:]}"))
                print(f"ERROR    {m['name']}: runner exit {res.returncode}")
    finally:
        shutil.rmtree(tmp, ignore_errors=True)
    elapsed = time.time() - t0
    total = len(MUTANTS)
    print(f"\nmutants: killed {killed}/{total} in {elapsed:.1f}s")
    if failures:
        for name, reason in failures:
            print(f"FAIL {name}: {reason}")
        return 1
    if killed != total:
        return 1
    print("ok: mutant-check")
    return 0


if __name__ == "__main__":
    sys.exit(main())
