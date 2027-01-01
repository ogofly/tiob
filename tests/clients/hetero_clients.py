#!/usr/bin/env python3
"""Heterogeneous external client matrix: Mosquitto CLI, MQTTX CLI and paho-mqtt (Python).

Usage:
    python3 tests/clients/hetero_clients.py [--bin ./tio] [--paho-python PATH] [--skip-paho]

Starts ./tio on a free port and checks real third-party MQTT 3.1.1 clients:
  - mosquitto_pub / mosquitto_sub: QoS 2 subscribe + QoS 2 publish, retained replay.
  - mqttx CLI (-V 3.1.1): QoS 2 subscribe/publish round-trip.
  - paho-mqtt (Python, installed in a uv venv with pinned version if --paho-python is not given):
    QoS 1/2 publish + self-subscribe + retained, verifies received QoS and payload.
"""
import argparse
import os
import socket
import subprocess
import sys
import tempfile
import time

PAHO_VERSION = "2.2.0"
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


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


def start_broker(bin_path):
    port = free_port()
    env = dict(os.environ)
    env["PORT"] = str(port)
    fd, log_path = tempfile.mkstemp(prefix="clients-tio-", suffix=".log")
    log = os.fdopen(fd, "wb")
    proc = subprocess.Popen([os.path.abspath(bin_path)], env=env, stdout=log, stderr=subprocess.STDOUT)
    if not wait_port(port):
        proc.kill()
        raise RuntimeError("tio did not listen")
    time.sleep(0.1)
    return proc, log, log_path, port


def stop_proc(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=2)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def ensure_paho_python(explicit):
    if explicit:
        return explicit
    venv = os.path.join(tempfile.gettempdir(), "tio-paho-venv")
    py = os.path.join(venv, "bin", "python")
    if os.path.exists(py) and os.path.exists(os.path.join(venv, "bin", "python")):
        probe = subprocess.run([py, "-c", "import paho.mqtt.client, importlib.metadata as m; print(m.version('paho-mqtt'))"],
                               capture_output=True, text=True)
        if probe.returncode == 0:
            return py
    if not os.path.exists(py):
        r = subprocess.run(["uv", "venv", "-q", venv], capture_output=True, text=True)
        if r.returncode != 0:
            raise RuntimeError("uv venv failed: " + r.stderr)
    r = subprocess.run(["uv", "pip", "install", "-q", "--python", py, "paho-mqtt==" + PAHO_VERSION],
                       capture_output=True, text=True)
    if r.returncode != 0:
        raise RuntimeError("uv pip install paho-mqtt failed: " + r.stderr)
    return py


def test_mosquitto(port):
    out_path = tempfile.mktemp(prefix="clients-mosq-", suffix=".out")
    with open(out_path, "wb") as out:
        sub = subprocess.Popen(["mosquitto_sub", "-h", "127.0.0.1", "-p", str(port),
                                "-t", "cli/mosq/#", "-q", "2", "-C", "1", "-W", "6", "-v"],
                               stdout=out, stderr=subprocess.STDOUT)
        time.sleep(0.5)
        r = subprocess.run(["mosquitto_pub", "-h", "127.0.0.1", "-p", str(port),
                            "-t", "cli/mosq/x", "-q", "2", "-m", "payload-mosq"],
                           capture_output=True, text=True, timeout=10)
        assert r.returncode == 0, "mosquitto_pub failed: " + r.stderr
        sub.wait(timeout=8)
    with open(out_path, "r", errors="replace") as f:
        out = f.read()
    os.unlink(out_path)
    assert sub.returncode == 0 and "cli/mosq/x payload-mosq" in out, (sub.returncode, out)

    # Retained message published by mosquitto is replayed to a fresh mosquitto_sub.
    r = subprocess.run(["mosquitto_pub", "-h", "127.0.0.1", "-p", str(port),
                        "-t", "cli/mosq/ret", "-q", "1", "-r", "-m", "retained-mosq"], capture_output=True, timeout=10)
    assert r.returncode == 0
    time.sleep(0.2)
    r = subprocess.run(["mosquitto_sub", "-h", "127.0.0.1", "-p", str(port),
                        "-t", "cli/mosq/ret", "-q", "1", "-C", "1", "-W", "4", "-v"],
                       capture_output=True, text=True, timeout=8)
    assert r.returncode == 0 and "cli/mosq/ret retained-mosq" in r.stdout, (r.returncode, r.stdout, r.stderr)


def test_mqttx(port):
    out_path = tempfile.mktemp(prefix="clients-mqttx-", suffix=".out")
    with open(out_path, "wb") as out:
        env = dict(os.environ)
        env["NO_COLOR"] = "1"
        sub = subprocess.Popen(["mqttx", "sub", "-V", "3.1.1", "-h", "127.0.0.1", "-p", str(port),
                                "-i", "mqttx-sub", "-q", "2", "-t", "cli/mqttx/#", "-v"],
                               stdout=out, stderr=subprocess.STDOUT, env=env)
        # Wait until mqttx reports it subscribed.
        end = time.time() + 5.0
        ready = False
        while time.time() < end:
            try:
                with open(out_path, "r", errors="replace") as f:
                    text = f.read()
                if "Subscribed" in text or "subscribed" in text.lower():
                    ready = True
                    break
            except OSError:
                pass
            if sub.poll() is not None:
                break
            time.sleep(0.05)
        r = subprocess.run(["mqttx", "pub", "-V", "3.1.1", "-h", "127.0.0.1", "-p", str(port),
                            "-i", "mqttx-pub", "-q", "2", "-t", "cli/mqttx/x", "-m", "payload-mqttx"],
                           capture_output=True, text=True, env=env, timeout=10)
        time.sleep(0.6)
        stop_proc(sub)
    with open(out_path, "r", errors="replace") as f:
        out = f.read()
    os.unlink(out_path)
    assert r.returncode == 0, "mqttx pub failed: " + r.stdout + r.stderr
    assert ready or "payload-mqttx" in out, "mqttx sub did not subscribe in time; output:\n" + out
    assert "payload-mqttx" in out, "mqttx sub did not receive payload; output:\n" + out


def test_paho(port, paho_python):
    r = subprocess.run([paho_python, os.path.join(ROOT, "tests", "clients", "paho_check.py"),
                        "127.0.0.1", str(port)], capture_output=True, text=True, timeout=20)
    assert r.returncode == 0, "paho check failed: " + r.stdout + r.stderr


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="./tio")
    ap.add_argument("--paho-python", default="")
    ap.add_argument("--skip-paho", action="store_true")
    args = ap.parse_args()
    if not os.path.exists(args.bin):
        print(f"missing broker binary: {args.bin} (run blood build)")
        return 2
    proc, log, log_path, port = start_broker(args.bin)
    failed = 0
    try:
        for name, fn in [
            ("mosquitto cli", lambda: test_mosquitto(port)),
            ("mqttx cli 3.1.1", lambda: test_mqttx(port)),
            ("paho-mqtt python", lambda: test_paho(port, ensure_paho_python(args.paho_python))),
        ]:
            if args.skip_paho and name.startswith("paho"):
                continue
            try:
                fn()
                print(f"ok: clients/{name}")
            except Exception as e:
                failed += 1
                print(f"FAIL: clients/{name}: {type(e).__name__}: {e}")
        if proc.poll() is not None:
            failed += 1
            print("FAIL: broker exited during client checks")
    finally:
        stop_proc(proc)
        try:
            log.close()
        except OSError:
            pass
        try:
            os.unlink(log_path)
        except OSError:
            pass
    print(f"clients: 3 checks, {failed} failed")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
