import os
import random
import time
from datetime import datetime, timezone

import requests

GATEWAY_URL = os.getenv("GATEWAY_URL", "http://localhost:7000/measurements")
DEVICE_ID = os.getenv("DEVICE_ID", "sensor-001")
DEVICE_TOKEN = os.getenv("DEVICE_TOKEN", "warehouse-demo-token")
SAMPLE_INTERVAL_SECONDS = float(os.getenv("SAMPLE_INTERVAL_SECONDS", "3"))


def utc_now():
    return datetime.now(timezone.utc).isoformat()


print(
    f"Sensor {DEVICE_ID} skickar till gatewayn var {SAMPLE_INTERVAL_SECONDS:g} sekund",
    flush=True,
)

try:
    while True:
        payload = {
            "deviceId": DEVICE_ID,
            "deviceToken": DEVICE_TOKEN,
            "measuredAt": utc_now(),
            "temperature": round(random.uniform(18.0, 34.0), 1),
            "unit": "celsius",
        }
        try:
            response = requests.post(GATEWAY_URL, json=payload, timeout=3)
            if response.ok:
                print(
                    f"HTTP → GATEWAY {response.status_code} "
                    f"{payload['temperature']} °C",
                    flush=True,
                )
            else:
                print(
                    f"REJECTED {response.status_code} {response.json().get('error')}",
                    flush=True,
                )
        except requests.RequestException as error:
            print(f"GATEWAY OFFLINE {error}", flush=True)
        time.sleep(SAMPLE_INTERVAL_SECONDS)
except KeyboardInterrupt:
    pass
