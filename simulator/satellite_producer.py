"""
Satellite Telemetry Simulator
Produces simulated telemetry from N satellites across multiple ground stations to Kafka.
Supports idempotent production for exactly-once publishing semantics.
"""

import json
import random
import time
import signal
import sys
from datetime import datetime, timezone

from confluent_kafka import Producer

sys.path.insert(0, "..")
import config


def delivery_callback(err, msg):
    if err:
        print(f"ERROR: Message delivery failed: {err}")
    else:
        print(f"  -> {msg.topic()} [{msg.partition()}] @ offset {msg.offset()}", end="\r")


def generate_telemetry(satellite_id: str, source_id: str, inject_anomaly: bool) -> dict:
    """Generate a single telemetry reading."""
    if inject_anomaly:
        anomaly_type = random.choice(["signal", "latency", "power"])
        signal = random.uniform(-120, -105) if anomaly_type == "signal" else random.uniform(-90, -60)
        latency = random.uniform(400, 500) if anomaly_type == "latency" else random.uniform(10, 200)
        power = random.uniform(0, 10) if anomaly_type == "power" else random.uniform(30, 100)
    else:
        signal = random.uniform(-95, -60)
        latency = random.uniform(10, 200)
        power = random.uniform(30, 100)

    return {
        "satellite_id": satellite_id,
        "source_id": source_id,
        "ts": datetime.now(timezone.utc).isoformat(),
        "signal_strength": round(signal, 2),
        "latency_ms": round(latency, 2),
        "power_level": round(power, 2),
    }


def main():
    producer_conf = {
        "bootstrap.servers": config.KAFKA_BOOTSTRAP_SERVERS,
        "enable.idempotence": True,
        "acks": "all",
        "retries": 5,
        "max.in.flight.requests.per.connection": 5,
        "client.id": "satellite-simulator",
    }
    producer = Producer(producer_conf)

    satellite_ids = [f"SAT-{i:04d}" for i in range(config.NUM_SATELLITES)]
    source_ids = [f"GS-{j:02d}" for j in range(config.NUM_SOURCES)]

    running = True

    def shutdown(signum, frame):
        nonlocal running
        print("\nShutting down simulator...")
        running = False

    signal.signal(signal.SIGINT, shutdown)
    signal.signal(signal.SIGTERM, shutdown)

    print(f"Starting simulator: {config.NUM_SATELLITES} satellites, {config.NUM_SOURCES} ground stations")
    print(f"Publishing to topic '{config.KAFKA_TOPIC}' at {config.KAFKA_BOOTSTRAP_SERVERS}")
    batch = 0

    while running:
        batch += 1
        # Each batch: every satellite reports from one random ground station
        for sat_id in satellite_ids:
            src_id = random.choice(source_ids)
            inject = random.random() < config.ANOMALY_PROBABILITY
            record = generate_telemetry(sat_id, src_id, inject)

            producer.produce(
                topic=config.KAFKA_TOPIC,
                key=sat_id,
                value=json.dumps(record),
                callback=delivery_callback,
            )

        producer.poll(0)
        if batch % 10 == 0:
            print(f"\n[Batch {batch}] Produced {batch * config.NUM_SATELLITES} records total")

        time.sleep(config.EMIT_INTERVAL_SEC)

    producer.flush(timeout=10)
    print("Simulator stopped.")


if __name__ == "__main__":
    main()
