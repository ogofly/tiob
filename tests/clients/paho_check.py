#!/usr/bin/env python3
"""paho-mqtt (MQTT 3.1.1) client interoperability check against a running broker.

Usage: <paho-python> tests/clients/paho_check.py HOST PORT
"""
import sys
import threading
import time

import paho.mqtt.client as mqtt


def main():
    host = sys.argv[1]
    port = int(sys.argv[2])
    received = {}
    got = threading.Event()
    subscribed = threading.Event()
    connected = threading.Event()

    def on_connect(client, userdata, flags, reason_code, properties=None):
        value = getattr(reason_code, "value", reason_code)
        assert value == 0, f"connect failed: {reason_code}"
        connected.set()
        client.subscribe("paho/#", qos=2)

    def on_subscribe(client, userdata, mid, reason_codes, properties=None):
        # paho 2.x passes ReasonCode list; accepted QoS must be 2.
        codes = [getattr(rc, "value", rc) for rc in reason_codes]
        assert codes == [2], f"unexpected SUBACK: {codes}"
        subscribed.set()

    def on_message(client, userdata, msg):
        received[msg.topic] = (msg.payload, msg.qos)
        if "paho/q1" in received and "paho/q2" in received and "paho/r" in received:
            got.set()

    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="paho-check",
                         protocol=mqtt.MQTTv311, clean_session=True)
    client.on_connect = on_connect
    client.on_subscribe = on_subscribe
    client.on_message = on_message
    client.connect(host, port, keepalive=30)
    client.loop_start()
    try:
        assert connected.wait(3.0), "paho did not connect"
        assert subscribed.wait(3.0), "paho did not subscribe"
        client.publish("paho/q1", b"one", qos=1).wait_for_publish(3.0)
        client.publish("paho/q2", b"two", qos=2).wait_for_publish(3.0)
        client.publish("paho/r", b"ret", qos=1, retain=True).wait_for_publish(3.0)
        assert got.wait(4.0), f"missing messages: {received}"
        assert received["paho/q1"] == (b"one", 1), received
        assert received["paho/q2"] == (b"two", 2), received
        assert received["paho/r"] == (b"ret", 1), received
        print("ok: paho-mqtt 3.1.1 pub/sub qos1/qos2 retained")
        return 0
    finally:
        try:
            client.disconnect()
        except Exception:
            pass
        client.loop_stop()


if __name__ == "__main__":
    sys.exit(main())
