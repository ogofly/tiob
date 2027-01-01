#!/bin/sh
# P2 client matrix: Mosquitto CLI, MQTTX CLI (3.1.1) and paho-mqtt (uv venv).
set -eu
cd "$(dirname "$0")/.."
python3 tests/clients/hetero_clients.py --bin ./tio "$@"
