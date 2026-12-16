import random
import re
from datetime import datetime, timezone
from pathlib import Path

from generator import HOURLY_FACTORS, INTERVALS_PER_DAY, Meter, load_meters, make_reading, reading_kwh

METERS_CSV = Path(__file__).resolve().parents[2] / "data" / "meters.csv"


class NoNoise:
    """Stand-in for random.Random whose uniform() always returns the middle of the range."""

    def uniform(self, a, b):
        return (a + b) / 2


def test_load_meters_reads_csv_and_respects_limit():
    """Input: data/meters.csv. Expected: 50 meters starting with MT_002; limit=5 keeps 5 (KF-01)."""
    meters = load_meters(METERS_CSV)
    assert len(meters) == 50
    assert meters[0] == Meter("MT_002", 674.57)
    assert len(load_meters(METERS_CSV, limit=5)) == 5


def test_reading_kwh_stays_within_noise_band():
    """Input: 200 random readings per hour. Expected: every value within +-10 % of average x factor (KF-01)."""
    rng = random.Random(42)
    average_interval = 1000 / INTERVALS_PER_DAY
    for hour, factor in enumerate(HOURLY_FACTORS):
        for _ in range(200):
            value = reading_kwh(1000, hour, rng)
            assert average_interval * factor * 0.9 - 1e-4 <= value <= average_interval * factor * 1.1 + 1e-4


def test_one_day_of_readings_sums_to_the_daily_average():
    """Input: 96 readings of one day without noise. Expected: their sum equals avg_daily_kwh within 1 % (KF-01)."""
    total = sum(reading_kwh(1000, hour, NoNoise()) for hour in range(24) for _ in range(4))
    assert abs(total - 1000) / 1000 < 0.01


def test_make_reading_follows_the_contract():
    """Input: MT_002 at 19:00 UTC in July (20:00 in Lisbon). Expected: contract fields, UTC ts, factor of 20:00 (KF-01)."""
    now = datetime(2026, 7, 1, 19, 0, 5, tzinfo=timezone.utc)
    reading = make_reading(Meter("MT_002", 674.57), now, NoNoise())

    assert set(reading) == {"meter_id", "ts", "kwh", "voltage"}
    assert reading["meter_id"] == "MT_002"
    assert re.fullmatch(r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z", reading["ts"])
    assert reading["ts"] == "2026-07-01T19:00:05Z"
    assert reading["kwh"] == round(674.57 / INTERVALS_PER_DAY * HOURLY_FACTORS[20], 4)
    assert 0 <= reading["kwh"] <= 10000
    assert 207 <= reading["voltage"] <= 253
