import json
import os
import random
import socket
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Consumer, KafkaException, Producer
import pika

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
TELEMETRY_TOPIC = "telemetry"
PROCESSED_ALERTS_TOPIC = "processed-alerts"
DLQ_EVENTS_TOPIC = "alert-dlq-events"
ALERT_QUEUE = "alert-jobs"
DLQ_QUEUE = "alert-dlq"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def kafka_producer():
    while True:
        try:
            producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
            producer.list_topics(timeout=5)
            return producer
        except KafkaException:
            print("Väntar på Kafka...", flush=True)
            time.sleep(2)


def kafka_consumer(group_id, topics):
    while True:
        try:
            consumer = Consumer(
                {
                    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
                    "group.id": group_id,
                    "auto.offset.reset": "earliest",
                    "enable.auto.commit": True,
                }
            )
            consumer.subscribe(topics)
            consumer.list_topics(timeout=5)
            return consumer
        except KafkaException:
            print("Väntar på Kafka...", flush=True)
            time.sleep(2)


def rabbitmq_channel():
    while True:
        try:
            connection = pika.BlockingConnection(
                pika.ConnectionParameters(host=RABBITMQ_HOST)
            )
            channel = connection.channel()
            channel.queue_declare(queue=ALERT_QUEUE, durable=True)
            channel.queue_declare(queue=DLQ_QUEUE, durable=True)
            return connection, channel
        except pika.exceptions.AMQPConnectionError:
            print("Väntar på RabbitMQ...", flush=True)
            time.sleep(2)


def publish_kafka(producer, topic, payload, key=None):
    producer.produce(
        topic,
        key=key,
        value=json.dumps(payload).encode("utf-8"),
    )
    producer.poll(0)


def measurement(sequence):
    temperature = round(random.uniform(20.0, 29.0), 1)
    if sequence % 5 == 0:
        temperature = round(random.uniform(31.0, 36.0), 1)

    return {
        "eventId": str(uuid.uuid4()),
        "type": "MeasurementReceived",
        "deviceId": "sensor-001",
        "occurredAt": utc_now(),
        "temperature": temperature,
        "unit": "celsius",
        "simulateFailure": sequence % 15 == 0,
    }


def run_producer():
    producer = kafka_producer()
    interval = float(os.getenv("SAMPLE_INTERVAL_SECONDS", "2"))
    sequence = 1
    while True:
        event = measurement(sequence)
        publish_kafka(producer, TELEMETRY_TOPIC, event, event["deviceId"])
        print(
            f"KAFKA {TELEMETRY_TOPIC} {event['deviceId']} "
            f"{event['temperature']} °C",
            flush=True,
        )
        sequence += 1
        time.sleep(interval)


def messages(consumer):
    while True:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            print(f"Kafka väntar på topic/partition: {message.error()}", flush=True)
            time.sleep(1)
            continue
        yield message, json.loads(message.value().decode("utf-8"))


def run_stream_consumer(name):
    consumer = kafka_consumer(name, [TELEMETRY_TOPIC])
    print(f"{name} läser alla events från Kafka-topic {TELEMETRY_TOPIC}", flush=True)
    try:
        for message, event in messages(consumer):
            print(
                f"{name.upper()} partition={message.partition()} "
                f"offset={message.offset()} {event['temperature']} °C",
                flush=True,
            )
    finally:
        consumer.close()


def run_router():
    consumer = kafka_consumer("alert-router", [TELEMETRY_TOPIC])
    connection, channel = rabbitmq_channel()
    limit = float(os.getenv("TEMPERATURE_LIMIT", "30"))
    print(f"Router skapar RabbitMQ-jobb över {limit:g} °C", flush=True)
    try:
        for message, event in messages(consumer):
            if float(event["temperature"]) <= limit:
                continue
            job = {
                "jobId": str(uuid.uuid4()),
                "type": "SendTemperatureAlert",
                "eventId": event["eventId"],
                "deviceId": event["deviceId"],
                "temperature": event["temperature"],
                "attempt": 1,
                "simulateFailure": event["simulateFailure"],
            }
            channel.basic_publish(
                exchange="",
                routing_key=ALERT_QUEUE,
                body=json.dumps(job),
                properties=pika.BasicProperties(delivery_mode=2),
            )
            print(
                f"QUEUE {job['jobId']} från Kafka offset {message.offset()}",
                flush=True,
            )
    finally:
        consumer.close()
        connection.close()


def run_alert_worker():
    connection, channel = rabbitmq_channel()
    producer = kafka_producer()
    worker = socket.gethostname()
    max_attempts = int(os.getenv("MAX_ATTEMPTS", "3"))
    channel.basic_qos(prefetch_count=1)
    print(f"Worker {worker} väntar på RabbitMQ-jobb", flush=True)

    def handle_job(channel, method, properties, body):
        job = json.loads(body.decode("utf-8"))
        if job["simulateFailure"]:
            if int(job["attempt"]) < max_attempts:
                job["attempt"] = int(job["attempt"]) + 1
                channel.basic_publish(
                    exchange="",
                    routing_key=ALERT_QUEUE,
                    body=json.dumps(job),
                    properties=pika.BasicProperties(delivery_mode=2),
                )
                print(
                    f"RETRY {job['jobId']} försök {job['attempt']}/{max_attempts}",
                    flush=True,
                )
                time.sleep(1)
            else:
                failed = {
                    **job,
                    "reason": "simulerat permanent fel",
                    "failedAt": utc_now(),
                }
                channel.basic_publish(
                    exchange="",
                    routing_key=DLQ_QUEUE,
                    body=json.dumps(failed),
                    properties=pika.BasicProperties(delivery_mode=2),
                )
                publish_kafka(producer, DLQ_EVENTS_TOPIC, failed, job["jobId"])
                print(f"DLQ {job['jobId']} efter {max_attempts} försök", flush=True)
            channel.basic_ack(delivery_tag=method.delivery_tag)
            return

        processed = {**job, "worker": worker, "processedAt": utc_now()}
        publish_kafka(producer, PROCESSED_ALERTS_TOPIC, processed, job["jobId"])
        print(
            f"ALERT {worker} behandlade {job['jobId']}: "
            f"{job['deviceId']} är {job['temperature']} °C",
            flush=True,
        )
        channel.basic_ack(delivery_tag=method.delivery_tag)

    channel.basic_consume(queue=ALERT_QUEUE, on_message_callback=handle_job)
    try:
        channel.start_consuming()
    finally:
        producer.flush(5)
        connection.close()


def main():
    if len(sys.argv) < 2:
        raise SystemExit("Använd: producer | stream-consumer NAME | router | alert-worker")

    role = sys.argv[1]
    if role == "producer":
        run_producer()
    elif role == "stream-consumer" and len(sys.argv) == 3:
        run_stream_consumer(sys.argv[2])
    elif role == "router":
        run_router()
    elif role == "alert-worker":
        run_alert_worker()
    else:
        raise SystemExit(f"Okänd roll: {' '.join(sys.argv[1:])}")


if __name__ == "__main__":
    main()
