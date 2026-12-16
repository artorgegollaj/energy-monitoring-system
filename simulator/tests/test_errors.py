import json
import random
from datetime import datetime

import pytest

from errors import ERROR_TYPES, UNKNOWN_METER_ID, choose_error, inject, parse_error_types

READING = {"meter_id": "MT_002", "ts": "2026-11-30T10:15:00Z", "kwh": 1.84, "voltage": 229.6}


def one_message(error_type, seed=1):
    values = inject(READING, error_type, random.Random(seed))
    assert len(values) == 1
    return json.loads(values[0])


def test_null_kwh():
    """Input: valid reading, null_kwh. Expected: kwh is null, other fields unchanged (KF-03)."""
    message = one_message("null_kwh")
    assert message["kwh"] is None
    assert message["meter_id"] == "MT_002"


def test_negative_kwh():
    """Input: kwh 1.84, negative_kwh. Expected: kwh -1.84 (KF-02)."""
    assert one_message("negative_kwh")["kwh"] == -1.84


def test_spike_is_5_to_10_times_the_value():
    """Input: kwh 1.84, spike, 100 seeds. Expected: kwh between 9.2 and 18.4, still valid (KF-05)."""
    for seed in range(100):
        assert 1.84 * 5 <= one_message("spike", seed)["kwh"] <= 1.84 * 10


def test_unknown_meter():
    """Input: unknown_meter. Expected: meter_id MT_999, which is not in meters (KF-02)."""
    assert one_message("unknown_meter")["meter_id"] == UNKNOWN_METER_ID


def test_future_ts_is_more_than_one_hour_ahead():
    """Input: ts 10:15Z, future_ts, 100 seeds. Expected: ts 2-24 hours later, same format (KF-02)."""
    original = datetime.strptime(READING["ts"], "%Y-%m-%dT%H:%M:%SZ")
    for seed in range(100):
        ts = datetime.strptime(one_message("future_ts", seed)["ts"], "%Y-%m-%dT%H:%M:%SZ")
        assert 2 * 3600 <= (ts - original).total_seconds() <= 24 * 3600


def test_malformed_json_cannot_be_parsed():
    """Input: malformed_json. Expected: one message that is not valid JSON (KF-03)."""
    values = inject(READING, "malformed_json", random.Random(1))
    assert len(values) == 1
    with pytest.raises(json.JSONDecodeError):
        json.loads(values[0])


def test_missing_field_drops_one_required_field():
    """Input: missing_field, 50 seeds. Expected: exactly one of meter_id/ts/kwh missing, each seen (KF-02)."""
    dropped = set()
    for seed in range(50):
        missing = set(READING) - set(one_message("missing_field", seed))
        assert len(missing) == 1 and missing <= {"meter_id", "ts", "kwh"}
        dropped |= missing
    assert dropped == {"meter_id", "ts", "kwh"}


def test_duplicate_sends_the_same_message_twice():
    """Input: duplicate. Expected: two identical, valid messages (KF-03)."""
    values = inject(READING, "duplicate", random.Random(1))
    assert len(values) == 2 and values[0] == values[1]
    assert json.loads(values[0]) == READING


def test_choose_error_follows_the_rate():
    """Input: rate 0.1 over 10000 draws; rate 0. Expected: about 10 % errors, every type; none at rate 0 (KF-03)."""
    rng = random.Random(7)
    chosen = [choose_error(0.1, ERROR_TYPES, rng) for _ in range(10000)]
    errors = [error for error in chosen if error is not None]
    assert 0.09 <= len(errors) / len(chosen) <= 0.11
    assert set(errors) == set(ERROR_TYPES)
    assert all(choose_error(0, ERROR_TYPES, rng) is None for _ in range(1000))


def test_parse_error_types():
    """Input: '', 'spike, duplicate', 'bogus'. Expected: all types, the two types, ValueError."""
    assert parse_error_types("") == ERROR_TYPES
    assert parse_error_types("spike, duplicate") == ["spike", "duplicate"]
    with pytest.raises(ValueError):
        parse_error_types("bogus")
