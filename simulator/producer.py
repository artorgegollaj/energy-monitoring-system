"""Simulated smart meters: every INTERVAL_SECONDS sends one reading per meter to Kafka (task A2).

Message format: docs/kafka-contract.md. The message key is meter_id, so all
readings of one meter go to the same partition and keep their order.

Configuration from environment variables (see .env.example):
  KAFKA_BOOTSTRAP   broker address (default localhost:9092; inside Compose kafka:29092)
  TOPIC             topic name (default meter-readings)
  INTERVAL_SECONDS  seconds between two rounds of readings (default 5)
  METERS_LIMIT      how many meters of data/meters.csv to simulate, 0 = all (default 0)
  METERS_FILE       path of meters.csv (default data/meters.csv of the repo)
  ERROR_RATE        share of readings turned into a deliberate error, 0..1 (default 0)
  ERROR_TYPES       comma-separated error types of errors.py, empty = all (default all)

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

from errors import choose_error, inject, parse_error_types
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
        "error_rate": float(os.environ.get("ERROR_RATE", "0")),
    }
    if config["interval"] <= 0:
        sys.exit("ERROR: INTERVAL_SECONDS must be greater than 0")
    if not 0 <= config["error_rate"] <= 1:
        sys.exit("ERROR: ERROR_RATE must be between 0 and 1")
    try:
        config["error_types"] = parse_error_types(os.environ.get("ERROR_TYPES", ""))
    except ValueError as exc:
        sys.exit(f"ERROR: ERROR_TYPES: {exc}")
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
    injected = {error_type: 0 for error_type in config["error_types"]}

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
    if config["error_rate"] > 0:
        log.info("injecting errors: rate %s, types %s", config["error_rate"], ",".join(config["error_types"]))
    while running:
        started = time.monotonic()
        now = datetime.now(timezone.utc)
        for meter in meters:
            reading = make_reading(meter, now, rng)
            error_type = choose_error(config["error_rate"], config["error_types"], rng)
            if error_type is None:
                values = [json.dumps(reading)]
            else:
                values = inject(reading, error_type, rng)
                injected[error_type] += 1
                # One JSON object per injected error, to compare later with what Spark rejects.
                log.warning(json.dumps({"event": "error_injected", "type": error_type,
                                        "meter_id": meter.meter_id, "ts": reading["ts"]}))
            for value in values:
                send(producer, config["topic"], meter.meter_id, value, on_delivery)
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
    if config["error_rate"] > 0:
        log.info("injected errors: %d in total, by type %s", sum(injected.values()), json.dumps(injected))


if __name__ == "__main__":
    main()
