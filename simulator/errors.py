"""Deliberate errors for the simulator (task A3).

With probability ERROR_RATE a reading is turned into a faulty message, so the
validation in Spark Streaming (A4) and the anomaly alerts (A6) can be shown
in a controlled way. Pure functions without Kafka, so every type is tested.
The expected outcome of each type is in docs/kafka-contract.md, section 6.
"""

import json
from datetime import datetime, timedelta

ERROR_TYPES = [
    "null_kwh",
    "negative_kwh",
    "spike",
    "unknown_meter",
    "future_ts",
    "malformed_json",
    "missing_field",
    "duplicate",
]
UNKNOWN_METER_ID = "MT_999"  # the dataset only has MT_001 ... MT_370
REQUIRED_FIELDS = ["meter_id", "ts", "kwh"]
TS_FORMAT = "%Y-%m-%dT%H:%M:%SZ"


def parse_error_types(text):
    """'spike,duplicate' -> ['spike', 'duplicate']; an empty text means all types."""
    types = [name.strip() for name in text.split(",") if name.strip()]
    if not types:
        return list(ERROR_TYPES)
    unknown = sorted(set(types) - set(ERROR_TYPES))
    if unknown:
        raise ValueError(f"unknown error types {unknown}, valid: {', '.join(ERROR_TYPES)}")
    return types


def choose_error(error_rate, error_types, rng):
    """Returns a random error type with probability error_rate, otherwise None."""
    if rng.random() < error_rate:
        return rng.choice(error_types)
    return None


def inject(reading, error_type, rng):
    """Returns the message values (JSON text) to send instead of a valid reading."""
    if error_type == "malformed_json":
        text = json.dumps(reading)
        return [text[: len(text) // 2]]  # cut in the middle: no longer valid JSON
    if error_type == "duplicate":
        text = json.dumps(reading)
        return [text, text]  # the same message twice

    bad = dict(reading)
    if error_type == "null_kwh":
        bad["kwh"] = None
    elif error_type == "negative_kwh":
        bad["kwh"] = -reading["kwh"] if reading["kwh"] > 0 else -1.0
    elif error_type == "spike":
        # 5-10x the normal value: valid by the contract, but an anomaly for A6
        bad["kwh"] = round(reading["kwh"] * rng.uniform(5, 10), 4)
    elif error_type == "unknown_meter":
        bad["meter_id"] = UNKNOWN_METER_ID
    elif error_type == "future_ts":
        ts = datetime.strptime(reading["ts"], TS_FORMAT) + timedelta(hours=rng.uniform(2, 24))
        bad["ts"] = ts.strftime(TS_FORMAT)
    elif error_type == "missing_field":
        del bad[rng.choice(REQUIRED_FIELDS)]
    else:
        raise ValueError(f"unknown error type: {error_type}")
    return [json.dumps(bad)]
