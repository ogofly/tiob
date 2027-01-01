#!/usr/bin/env python3
"""Clean-room MQTT 3.1.1 conformance suite for ./tio (and Mosquitto calibration).

Usage:
  python3 tests/conformance/run.py [--bin ./tio] [--list] [-k NAME|CLAUSE]...
                                   [--json-out FILE] [--timeout SECONDS]
  python3 tests/conformance/run.py --mosquitto [--list] [-k ...] [--json-out FILE]
"""
import argparse
import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
import traceback

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)

import peer
from peer import CheckError, SkipTest, TestContext, collect_tests, hexs

MODULES = [
    "framing_utf8",
    "connect",
    "publish",
    "subscribe",
    "unsubscribe_ping_disconnect",
    "qos1",
    "qos2",
    "retained",
    "topics",
    "will_keepalive",
    "session",
]

ALIASES = {
    "MQTT-3-8.3-4": "MQTT-3.8.3-4",
    "MQTT-3.8.3-4": "MQTT-3-8.3-4",
    "MQTT-3.1.2.7": "MQTT-3.1.2-7",
    "MQTT-3.1.2-7": "MQTT-3.1.2.7",
}


class TestTimeout(Exception):
    pass


class BrokerProcess:
    def __init__(self, target, bin_path=None):
        self.target = target
        self.bin_path = bin_path
        self.proc = None
        self.port = None
        self.log_path = None
        self.log_file = None
        self.tmpdir = None

    def _free_port(self):
        s = socket.socket()
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
        s.close()
        return port

    def start(self):
        self.port = self._free_port()
        self.tmpdir = tempfile.mkdtemp(prefix="tio-conformance-")
        self.log_path = os.path.join(self.tmpdir, "broker.log")
        self.log_file = open(self.log_path, "wb")
        if self.target == "mosquitto":
            mosq = shutil.which("mosquitto")
            if not mosq:
                raise RuntimeError("mosquitto not found in PATH")
            conf = os.path.join(self.tmpdir, "mosquitto.conf")
            with open(conf, "w") as f:
                f.write(
                    f"listener {self.port} 127.0.0.1\n"
                    "allow_anonymous true\n"
                    "persistence false\n"
                )
            self.cmd = [mosq, "-c", conf]
            self.proc = subprocess.Popen(self.cmd, stdout=self.log_file,
                                         stderr=subprocess.STDOUT)
        else:
            bin_path = os.path.abspath(self.bin_path)
            if not os.path.exists(bin_path):
                raise RuntimeError(f"broker binary not found: {bin_path}")
            env = dict(os.environ)
            env["PORT"] = str(self.port)
            self.cmd = [bin_path]
            self.proc = subprocess.Popen(self.cmd, env=env, stdout=self.log_file,
                                         stderr=subprocess.STDOUT)
        end = time.time() + 5.0
        last_err = None
        while time.time() < end:
            if self.proc.poll() is not None:
                raise RuntimeError(
                    f"broker exited during startup rc={self.proc.returncode}: "
                    + self._log_tail())
            try:
                c = socket.create_connection(("127.0.0.1", self.port), timeout=0.2)
                c.close()
                time.sleep(0.12)
                return self
            except OSError as exc:
                last_err = exc
                time.sleep(0.05)
        raise RuntimeError(f"broker did not listen on {self.port}: {last_err}: "
                           + self._log_tail())

    def _log_tail(self):
        try:
            with open(self.log_path, "rb") as f:
                return f.read()[-3000:].decode("utf-8", "replace")
        except OSError:
            return ""

    def stop(self):
        if self.proc is not None and self.proc.poll() is None:
            self.proc.terminate()
            try:
                self.proc.wait(timeout=3)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        try:
            if self.log_file:
                self.log_file.close()
        except OSError:
            pass
        if self.tmpdir:
            shutil.rmtree(self.tmpdir, ignore_errors=True)


def load_deviations(path):
    if not os.path.exists(path):
        return []
    with open(path, "r", encoding="utf-8") as f:
        data = json.load(f)
    if isinstance(data, dict):
        data = data.get("deviations", [])
    return data


def matches_deviation(case, entry, target):
    if entry.get("target", "mosquitto") != target:
        return False
    if entry.get("test") == case.name:
        return True
    ids = entry.get("ids") or []
    if isinstance(entry.get("id"), str):
        ids.append(entry["id"])
    return any(i in case.covers for i in ids)


def filter_matches(case, filters):
    if not filters:
        return True
    for f in filters:
        if f in case.name:
            return True
        if f in case.covers:
            return True
        alias = ALIASES.get(f)
        if alias and alias in case.covers:
            return True
        cf = ALIASES.get(f, f)
        for c in case.covers:
            if ALIASES.get(c, c) == cf:
                return True
    return False


def format_failure(name, case, exc, target, bin_arg, args):
    ids = ", ".join(case.covers) if case.covers else "(none)"
    if isinstance(exc, CheckError):
        expected = exc.expected if exc.expected is not None else "-"
        actual = exc.actual if exc.actual is not None else "-"
        message = exc.message
        detail = f"{message}; expected={expected}; actual={actual}"
        expected_s = expected
        actual_s = actual
    else:
        message = f"{type(exc).__name__}: {exc}"
        detail = message + "\n" + traceback.format_exc()
        expected_s = "-"
        actual_s = "-"
    if target == "mosquitto":
        rerun_cmd = f"python3 tests/conformance/run.py --mosquitto -k {name}"
    else:
        rerun_cmd = f"python3 tests/conformance/run.py --bin {bin_arg} -k {name}"
    block = (
        f"FAIL {name}\n"
        f"  clauses: [{ids}]\n"
        f"  detail: {message}\n"
        f"  expected: {expected_s}\n"
        f"  actual: {actual_s}\n"
        f"  rerun: {rerun_cmd}\n"
    )
    return block, detail


def main(argv=None):
    parser = argparse.ArgumentParser()
    parser.add_argument("--bin", default="./tio")
    parser.add_argument("--mosquitto", "--calibrate-mosquitto", dest="mosquitto",
                        action="store_true")
    parser.add_argument("--list", action="store_true")
    parser.add_argument("-k", dest="filters", action="append", default=[])
    parser.add_argument("--json-out", default=None)
    parser.add_argument("--timeout", type=float, default=15.0)
    parser.add_argument("--deviations",
                        default=os.path.join(HERE, "deviations.json"))
    args = parser.parse_args(argv)

    target = "mosquitto" if args.mosquitto else "tio"
    try:
        cases = collect_tests(MODULES)
    except Exception as exc:
        print(f"failed to load conformance tests: {exc}", file=sys.stderr)
        traceback.print_exc()
        return 2
    cases = [c for c in cases if filter_matches(c, args.filters)]

    if args.list:
        for c in cases:
            print(f"{c.name}\t{','.join(c.covers)}")
        return 0

    if not cases:
        print("no conformance tests selected", file=sys.stderr)
        return 2

    deviations = load_deviations(args.deviations) if target == "mosquitto" else []
    broker = BrokerProcess(target, args.bin)
    try:
        broker.start()
    except Exception as exc:
        print(f"failed to start {target}: {exc}", file=sys.stderr)
        return 2

    results = {}
    failures = []
    passed = failed = skipped = 0
    suite_t0 = time.time()
    try:
        for case in cases:
            ctx = TestContext(broker.port, target)
            ctx.test_name = case.name
            t0 = time.time()
            status = "pass"
            detail = ""
            exc_obj = None

            def _alarm(signum, frame):
                raise TestTimeout(f"test timed out after {args.timeout}s")

            old_handler = signal.signal(signal.SIGALRM, _alarm)
            signal.setitimer(signal.ITIMER_REAL, args.timeout)
            try:
                case.func(ctx)
            except SkipTest as exc:
                status = "skip"
                detail = str(exc)
                skipped += 1
            except Exception as exc:  # noqa: BLE001
                exc_obj = exc
                status = "fail"
                failed += 1
            finally:
                signal.setitimer(signal.ITIMER_REAL, 0)
                signal.signal(signal.SIGALRM, old_handler)
                try:
                    ctx.cleanup()
                except Exception:
                    pass
            seconds = round(time.time() - t0, 3)

            if status == "fail":
                block, jdetail = format_failure(case.name, case, exc_obj, target,
                                                args.bin, args)
                matched = None
                for entry in deviations:
                    if matches_deviation(case, entry, target):
                        matched = entry
                        break
                if matched is not None:
                    status = "skip"
                    failed -= 1
                    skipped += 1
                    detail = (f"known {target} deviation: {matched.get('reason', '')}; "
                              f"observed: {jdetail}")
                    print(f"SKIP {case.name} ({seconds:.3f}s) "
                          f"deviation: {matched.get('reason', '')}")
                else:
                    detail = jdetail
                    block = block.replace(
                        "  rerun:",
                        f"  ids-json: {json.dumps(case.covers)}\n  rerun:")
                    failures.append((case.name, case.covers, exc_obj, block))
                    print(block, end="")
            elif status == "skip":
                print(f"SKIP {case.name} ({seconds:.3f}s): {detail}")
            else:
                passed += 1
                print(f"PASS {case.name} ({seconds:.3f}s)")

            results[case.name] = {
                "ids": list(case.covers),
                "status": status,
                "seconds": seconds,
                "detail": detail,
            }
    finally:
        broker.stop()

    elapsed = round(time.time() - suite_t0, 3)
    summary = {
        "target": target,
        "total": len(results),
        "passed": passed,
        "failed": failed,
        "skipped": skipped,
        "seconds": elapsed,
    }
    print(
        f"\nSUMMARY target={target} total={len(results)} passed={passed} "
        f"failed={failed} skipped={skipped} seconds={elapsed}"
    )
    if failures:
        print("\nFAILED TESTS:")
        for name, ids, exc, block in failures:
            print(f"  {name} [{', '.join(ids)}]: {exc}")

    if args.json_out:
        out = {"tests": results, "summary": summary}
        with open(args.json_out, "w", encoding="utf-8") as f:
            json.dump(out, f, indent=2, ensure_ascii=False)
            f.write("\n")

    if failed > 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
