import json
import os
import threading
import time
import uuid
from collections import deque
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, Producer
from flask import Flask, jsonify, render_template
import pika

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
TEMPERATURE_LIMIT = float(os.getenv("TEMPERATURE_LIMIT", "30"))
TOPICS = ["telemetry", "processed-alerts", "alert-dlq-events"]
ALERT_QUEUE = "alert-jobs"
DLQ_QUEUE = "alert-dlq"

app = Flask(__name__)
measurements = deque(maxlen=30)
alerts = deque(maxlen=12)
dlq_events = deque(maxlen=12)
event_count = 0
state_lock = threading.Lock()


def wait_for_kafka():
    while True:
        try:
            producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
            producer.list_topics(timeout=5)
            return
        except KafkaException:
            print("Dashboard väntar på Kafka...", flush=True)
            time.sleep(2)


def consume_for_dashboard():
    global event_count
    wait_for_kafka()
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": f"web-dashboard-{uuid.uuid4()}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe(TOPICS)
    while True:
        message = consumer.poll(1.0)
        if message is None or message.error():
            continue
        try:
            item = json.loads(message.value().decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        item["kafkaPartition"] = message.partition()
        item["kafkaOffset"] = message.offset()
        with state_lock:
            if message.topic() == "telemetry":
                measurements.append(item)
                event_count += 1
            elif message.topic() == "processed-alerts":
                alerts.appendleft(item)
            elif message.topic() == "alert-dlq-events":
                dlq_events.appendleft(item)


def queue_metrics():
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(host=RABBITMQ_HOST, connection_attempts=3)
    )
    try:
        channel = connection.channel()
        alert_result = channel.queue_declare(queue=ALERT_QUEUE, durable=True)
        dlq_result = channel.queue_declare(queue=DLQ_QUEUE, durable=True)
        return {
            "queueLength": alert_result.method.message_count,
            "dlqLength": dlq_result.method.message_count,
        }
    finally:
        connection.close()


@app.get("/")
def index():
    return render_template("index.html", temperature_limit=TEMPERATURE_LIMIT)


@app.get("/health")
def health():
    try:
        queue_metrics()
        return jsonify(status="healthy")
    except pika.exceptions.AMQPError:
        return jsonify(status="unhealthy"), 503


@app.get("/api/state")
def state():
    try:
        rabbit_metrics = queue_metrics()
    except pika.exceptions.AMQPError:
        rabbit_metrics = {"queueLength": 0, "dlqLength": 0}

    with state_lock:
        measurement_items = list(measurements)
        alert_items = list(alerts)
        dlq_items = list(dlq_events)
        observed_events = event_count

    return jsonify(
        generatedAt=datetime.now(timezone.utc).isoformat(),
        temperatureLimit=TEMPERATURE_LIMIT,
        latestMeasurement=measurement_items[-1] if measurement_items else None,
        measurements=measurement_items,
        alerts=alert_items,
        dlq=dlq_items,
        metrics={
            "streamLength": observed_events,
            "queueLength": rabbit_metrics["queueLength"],
            "processedAlerts": len(alert_items),
            "dlqLength": rabbit_metrics["dlqLength"],
        },
    )


if __name__ == "__main__":
    threading.Thread(target=consume_for_dashboard, daemon=True).start()
    app.run(host="0.0.0.0", port=8080)
