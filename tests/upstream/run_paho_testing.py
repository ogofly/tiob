#!/usr/bin/env python3
"""External baseline: Eclipse paho.mqtt.testing MQTT 3.1.1 interoperability suite.

Clones eclipse-paho/paho.mqtt.testing at a pinned commit (cached under
~/.cache/tio-blood/paho.mqtt.testing), starts ./tio on a free port, and runs
interoperability/client_test.py against it.

Expected known failure (same as Mosquitto without an ACL config):
  - test_subscribe_failure: needs the broker to refuse subscription to
    "test/nosubscribe"; tio has no ACL layer yet, so it grants the subscription.
Every other test must pass.

Usage:
    python3 tests/upstream/run_paho_testing.py [--bin ./tio] [--repo DIR]
"""
import argparse
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import unittest

REPO_URL = "https://github.com/eclipse-paho/paho.mqtt.testing.git"
PINNED_COMMIT = "fdab9d2b1ce125385135e5d9f282a0ad315268cc"
EXPECTED_FAILURES = {
    "test_subscribe_failure":
        "requires broker-side subscription denial; verify-upstream runs tio and Mosquitto without an ACL config (ACL support exists since P4)",
}


def free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


def wait_port(port, timeout=4.0):
    end = time.time() + timeout
    while time.time() < end:
        try:
            c = socket.create_connection(("127.0.0.1", port), timeout=0.2)
            c.close()
            return True
        except OSError:
            time.sleep(0.05)
    return False


def ensure_suite(repo_arg):
    repo = repo_arg or os.path.join(os.path.expanduser("~"), ".cache", "tio-blood", "paho.mqtt.testing")
    git = os.path.join(repo, ".git")
    if not os.path.isdir(repo):
        os.makedirs(os.path.dirname(repo), exist_ok=True)
        r = subprocess.run(["git", "clone", "-q", REPO_URL, repo], capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError("clone paho.mqtt.testing failed: " + r.stderr)
    if os.path.isdir(git):
        head = subprocess.run(["git", "-C", repo, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        if head != PINNED_COMMIT:
            r = subprocess.run(["git", "-C", repo, "fetch", "-q", "origin", PINNED_COMMIT], capture_output=True, text=True)
            if r.returncode == 0:
                subprocess.run(["git", "-C", repo, "checkout", "-q", PINNED_COMMIT], capture_output=True)
            head = subprocess.run(["git", "-C", repo, "rev-parse", "HEAD"], capture_output=True, text=True).stdout.strip()
        if head != PINNED_COMMIT:
            raise RuntimeError(f"paho.mqtt.testing at {head}, expected {PINNED_COMMIT}")
    elif repo_arg:
        # Pre-extracted directory (no .git): accept only with the expected test files.
        pass
    if not os.path.exists(os.path.join(repo, "interoperability", "client_test.py")):
        raise RuntimeError("paho.mqtt.testing snapshot is incomplete")
    return repo


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--repo", default="")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    try:
        repo = ensure_suite(args.repo)
    except Exception as e:
        print(f"SKIP/FAIL: cannot prepare paho.mqtt.testing: {e}")
        return 2

    port = free_port()
    env = dict(os.environ)
    env["PORT"] = str(port)
    fd, log_path = tempfile.mkstemp(prefix="paho-testing-tio-", suffix=".log")
    log = os.fdopen(fd, "wb")
    proc = subprocess.Popen([os.path.abspath(args.bin)], env=env, stdout=log, stderr=subprocess.STDOUT)
    try:
        if not wait_port(port):
            print("broker did not listen")
            return 1
        time.sleep(0.1)
        interop = os.path.join(repo, "interoperability")
        sys.path.insert(0, repo)
        sys.path.insert(0, interop)
        import client_test  # noqa: E402

        client_test.host = "127.0.0.1"
        client_test.port = port
        client_test.topics = ("TopicA", "TopicA/B", "Topic/C", "TopicA/C", "/TopicA")
        client_test.wildtopics = ("TopicA/+", "+/C", "#", "/#", "/+", "+/+", "TopicA/#")
        client_test.nosubscribe_topics = ("test/nosubscribe",)
        suite = unittest.defaultTestLoader.loadTestsFromModule(client_test)
        result = unittest.TextTestRunner(verbosity=1).run(suite)
        ran = result.testsRun
        failed_names = set()
        for test, _tb in result.failures + result.errors:
            name = test._testMethodName if hasattr(test, "_testMethodName") else str(test)
            failed_names.add(name)
        unexpected = sorted(failed_names - set(EXPECTED_FAILURES))
        missing_expected = sorted(set(EXPECTED_FAILURES) - failed_names)
        print(f"paho.mqtt.testing @ {PINNED_COMMIT[:12]}: ran={ran} "
              f"failed={sorted(failed_names)} unexpected={unexpected}")
        for name in sorted(failed_names & set(EXPECTED_FAILURES)):
            print(f"allow: {name} -- {EXPECTED_FAILURES[name]}")
        if proc.poll() is not None:
            print("FAIL: broker exited during suite")
            return 1
        if ran < 10:
            print(f"FAIL: expected at least 10 tests, ran {ran}")
            return 1
        if unexpected or missing_expected:
            if missing_expected:
                print(f"note: expected failures that passed: {missing_expected}")
            return 1 if unexpected else 0
        print("ok: paho.mqtt.testing external baseline (all non-expected tests pass)")
        return 0
    finally:
        if proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait()
        try:
            log.close()
        except OSError:
            pass
        try:
            os.unlink(log_path)
        except OSError:
            pass


if __name__ == "__main__":
    sys.exit(main())
