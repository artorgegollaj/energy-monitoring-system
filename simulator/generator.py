"""Generates simulated meter readings that follow docs/kafka-contract.md (task A2).

Value of one reading = the meter's average 15-minute consumption (from
data/meters.csv) x the factor of the local hour of day x small random noise.
This logic is kept apart from Kafka so it can be tested on its own.
"""

import csv
from dataclasses import dataclass
from datetime import timezone
from zoneinfo import ZoneInfo

# One reading is the energy of one 15-minute interval, as in the historical dataset.
INTERVALS_PER_DAY = 96
NOISE = 0.10  # each value is multiplied by a random factor in [0.9, 1.1]
VOLTAGE_RANGE = (225.0, 235.0)  # inside the nominal 230 V +- 10 % of the contract

# The historical profile is in Portuguese local time, so the hour is taken in Lisbon.
LISBON = ZoneInfo("Europe/Lisbon")

# Average daily profile of the 50 meters in data/meters.csv, 2013-2014: each meter's
# 15-minute values divided by its own mean, averaged per local hour (00..23), then
# scaled so the 24 factors average 1. Lowest at 06:00 (0.72), highest at 20:00 (1.36).
HOURLY_FACTORS = [
    0.93, 0.83, 0.78, 0.76, 0.75, 0.74, 0.72, 0.82,  # 00-07
    0.96, 1.03, 1.05, 1.10, 1.07, 0.98, 1.00, 0.98,  # 08-15
    0.98, 1.03, 1.19, 1.35, 1.36, 1.32, 1.22, 1.07,  # 16-23
]


@dataclass(frozen=True)
class Meter:
    meter_id: str
    avg_daily_kwh: float


def load_meters(path, limit=0):
    """Reads data/meters.csv; limit > 0 keeps only the first `limit` meters."""
    with open(path, newline="", encoding="utf-8") as f:
        meters = [Meter(row["meter_id"], float(row["avg_daily_kwh"])) for row in csv.DictReader(f)]
    return meters[:limit] if limit > 0 else meters


def reading_kwh(avg_daily_kwh, local_hour, rng):
    """Energy (kWh) of one 15-minute interval of a meter at a local hour of the day."""
    average_interval = avg_daily_kwh / INTERVALS_PER_DAY
    noise = rng.uniform(1 - NOISE, 1 + NOISE)
    return round(average_interval * HOURLY_FACTORS[local_hour] * noise, 4)


def make_reading(meter, now, rng):
    """One reading as a dict ready for json.dumps. `now` must be timezone-aware."""
    return {
        "meter_id": meter.meter_id,
        "ts": now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "kwh": reading_kwh(meter.avg_daily_kwh, now.astimezone(LISBON).hour, rng),
        "voltage": round(rng.uniform(*VOLTAGE_RANGE), 1),
    }
