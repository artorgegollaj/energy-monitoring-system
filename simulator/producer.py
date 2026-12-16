"""Simulated smart meters: every INTERVAL_SECONDS sends one reading per meter to Kafka (task A2).

Message format: docs/kafka-contract.md. The message key is meter_id, so all
readings of one meter go to the same partition and keep their order.

Configuration from environment variables (see .env.example):
  KAFKA_BOOTSTRAP   broker address (default localhost:9092; inside Compose kafka:29092)
  TOPIC             topic name (default meter-readings)
  INTERVAL_SECONDS  seconds between two rounds of readings (default 5)
  METERS_LIMIT      how many meters of data/meters.csv to simulate, 0 = all (default 0)
  METERS_FILE       path of meters.csv (default data/meters.csv of the repo)

Usage: python simulator/producer.py   (stop with Ctrl+C or SIGTERM)
"""

import json
import logging
import os
import random
import signal
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer

from generator import load_meters, make_reading

DEFAULT_METERS_FILE = Path(__file__).resolve().parent.parent / "data" / "meters.csv"

log = logging.getLogger("simulator")


def load_config():
    config = {
        "bootstrap": os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        "topic": os.environ.get("TOPIC", "meter-readings"),
        "interval": float(os.environ.get("INTERVAL_SECONDS", "5")),
        "meters_limit": int(os.environ.get("METERS_LIMIT", "0")),
        "meters_file": os.environ.get("METERS_FILE", str(DEFAULT_METERS_FILE)),
    }
    if config["interval"] <= 0:
        sys.exit("ERROR: INTERVAL_SECONDS must be greater than 0")
    return config


def send(producer, topic, key, value, on_delivery):
    """Queues one message; produce() is asynchronous, the result arrives in on_delivery."""
    try:
        producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
    except BufferError:
        # The local queue is full: let the client deliver some messages, then try once more.
        producer.poll(1)
        producer.produce(topic, key=key, value=value, on_delivery=on_delivery)


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    config = load_config()
    meters = load_meters(config["meters_file"], config["meters_limit"])
    producer = Producer({
        "bootstrap.servers": config["bootstrap"],
        "client.id": "meter-simulator",
        "acks": "all",  # a message counts as delivered only when the broker has stored it
    })
    rng = random.Random()
    counts = {"sent": 0, "delivered": 0, "failed": 0}

    def on_delivery(err, msg):
        if err is not None:
            counts["failed"] += 1
            log.error("delivery failed for %s: %s", msg.key().decode(), err)
        else:
            counts["delivered"] += 1

    running = True

    def stop(signum, _frame):
        nonlocal running
        log.info("received %s, stopping", signal.Signals(signum).name)
        running = False

    signal.signal(signal.SIGTERM, stop)  # docker stop
    signal.signal(signal.SIGINT, stop)  # Ctrl+C

    log.info("sending %d meters every %s s to topic %s on %s",
             len(meters), config["interval"], config["topic"], config["bootstrap"])
    while running:
        started = time.monotonic()
        now = datetime.now(timezone.utc)
        for meter in meters:
            reading = make_reading(meter, now, rng)
            send(producer, config["topic"], meter.meter_id, json.dumps(reading), on_delivery)
            counts["sent"] += 1
        producer.poll(0)  # runs the delivery callbacks of messages delivered so far
        log.info("round at %s: sent %d, delivered %d, failed %d",
                 now.strftime("%H:%M:%S"), counts["sent"], counts["delivered"], counts["failed"])

        # Wait for the next round in small steps, so a stop signal is handled quickly.
        deadline = started + config["interval"]
        while running and time.monotonic() < deadline:
            time.sleep(0.2)

    # Deliver what is still in the local queue before exiting.
    not_delivered = producer.flush(10)
    log.info("stopped: sent %d, delivered %d, failed %d, not delivered %d",
             counts["sent"], counts["delivered"], counts["failed"], not_delivered)


if __name__ == "__main__":
    main()
