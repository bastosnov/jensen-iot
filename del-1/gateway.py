import json
import os
import threading
import time
from datetime import datetime, timezone

from flask import Flask, jsonify, request
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
EXPECTED_TOKEN = os.getenv("DEVICE_TOKEN", "warehouse-demo-token")
GATEWAY_ID = "gateway-001"
SENSOR_OFFLINE_AFTER_SECONDS = 8

app = Flask(__name__)
last_seen = {}
online_devices = set()
state_lock = threading.Lock()

mqtt_client = mqtt.Client(
    mqtt.CallbackAPIVersion.VERSION2,
    client_id=GATEWAY_ID,
)
mqtt_client.will_set(
    f"warehouse/status/{GATEWAY_ID}",
    "offline",
    qos=1,
    retain=True,
)


def on_connect(client, userdata, flags, reason_code, properties):
    print(f"Gateway ansluten till MQTT-brokern: {reason_code}", flush=True)
    client.publish(
        f"warehouse/status/{GATEWAY_ID}",
        "online",
        qos=1,
        retain=True,
    )


mqtt_client.on_connect = on_connect


def validate(measurement):
    required = {"deviceId", "deviceToken", "measuredAt", "temperature", "unit"}
    if not required.issubset(measurement):
        return "mätningen saknar obligatoriska fält"
    if measurement["deviceToken"] != EXPECTED_TOKEN:
        return f"fel token för {measurement['deviceId']}"
    try:
        float(measurement["temperature"])
    except (TypeError, ValueError):
        return "temperaturen är inte ett tal"
    return None


@app.get("/health")
def health():
    return jsonify(status="healthy")


@app.post("/measurements")
def measurements():
    measurement = request.get_json(silent=True)
    if not isinstance(measurement, dict):
        return jsonify(error="ogiltig JSON"), 400

    error = validate(measurement)
    if error:
        print(f"REJECT {error}", flush=True)
        return jsonify(error=error), 401 if "token" in error else 400

    device_id = measurement["deviceId"]
    temperature = float(measurement["temperature"])
    telemetry = {
        "deviceId": device_id,
        "measuredAt": measurement["measuredAt"],
        "receivedAt": datetime.now(timezone.utc).isoformat(),
        "temperature": temperature,
        "unit": measurement["unit"],
    }
    topic = f"warehouse/telemetry/{device_id}/temperature"
    mqtt_client.publish(topic, json.dumps(telemetry), qos=1, retain=True)
    mqtt_client.publish(
        f"warehouse/status/{device_id}",
        "online",
        qos=1,
        retain=True,
    )
    with state_lock:
        last_seen[device_id] = time.monotonic()
        online_devices.add(device_id)
    print(f"HTTP IN → MQTT {topic} {temperature} °C", flush=True)
    return jsonify(status="accepted", topic=topic), 202


def monitor_devices():
    while True:
        now = time.monotonic()
        with state_lock:
            offline = [
                device_id
                for device_id in online_devices
                if now - last_seen[device_id] > SENSOR_OFFLINE_AFTER_SECONDS
            ]
            for device_id in offline:
                online_devices.remove(device_id)
        for device_id in offline:
            mqtt_client.publish(
                f"warehouse/status/{device_id}",
                "offline",
                qos=1,
                retain=True,
            )
            print(f"TIMEOUT {device_id} offline", flush=True)
        time.sleep(1)


if __name__ == "__main__":
    mqtt_client.connect(MQTT_HOST, 1883, 60)
    mqtt_client.loop_start()
    threading.Thread(target=monitor_devices, daemon=True).start()
    app.run(host="0.0.0.0", port=7000)
