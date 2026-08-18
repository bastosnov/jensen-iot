import json
import os
import threading

from flask import Flask, jsonify
import paho.mqtt.client as mqtt

MQTT_HOST = os.getenv("MQTT_HOST", "localhost")
app = Flask(__name__)
latest_measurements = {}
device_statuses = {}
lock = threading.Lock()


def on_connect(client, userdata, flags, reason_code, properties):
    print(f"API anslutet till broker: {reason_code}", flush=True)
    client.subscribe("warehouse/telemetry/+/temperature", qos=1)
    client.subscribe("warehouse/status/+", qos=1)


def on_message(client, userdata, message):
    parts = message.topic.split("/")
    with lock:
        if parts[1] == "telemetry":
            payload = json.loads(message.payload.decode("utf-8"))
            latest_measurements[payload["deviceId"]] = payload
            print(f"API RECEIVE {payload['deviceId']} {payload['temperature']} °C", flush=True)
        elif parts[1] == "status":
            device_statuses[parts[2]] = message.payload.decode("utf-8")
            print(f"STATUS {parts[2]} {device_statuses[parts[2]]}", flush=True)


@app.get("/health")
def health():
    return jsonify(status="healthy")


@app.get("/devices")
def devices():
    with lock:
        sensor_statuses = {
            device_id
            for device_id in device_statuses
            if not device_id.startswith("gateway-")
        }
        ids = sorted(set(latest_measurements) | sensor_statuses)
        return jsonify([
            {
                "deviceId": device_id,
                "status": device_statuses.get(device_id, "unknown"),
                "latestMeasurement": latest_measurements.get(device_id),
            }
            for device_id in ids
        ])


def start_mqtt():
    client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2, client_id="warehouse-api")
    client.on_connect = on_connect
    client.on_message = on_message
    client.connect(MQTT_HOST, 1883, 60)
    client.loop_forever()


if __name__ == "__main__":
    threading.Thread(target=start_mqtt, daemon=True).start()
    app.run(host="0.0.0.0", port=8000)
