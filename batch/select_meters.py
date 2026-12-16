"""Selects the meters the project uses and writes data/meters.csv (task N1, steps 3-4).

Criterion: a meter is eligible when it already had data before the project
period (2013-2014) and, inside that period, it never has more than
MAX_ZERO_RUN zeros in a row. A long run of zeros means the meter was not
installed yet or stopped sending data. One hour (4 intervals) is tolerated,
because in March the daylight-saving change sets 01:00-01:45 to zero for most
meters (see batch/profile_dataset.py). From the eligible meters the first
N_METERS by ID are taken, so the choice is simple and reproducible.

Output columns: meter_id, first_day (first day with a non-zero value in the
whole dataset) and avg_daily_kwh (average daily consumption in the period).

Usage: python batch/select_meters.py [path]
       (default path: data/raw/LD2011_2014.txt)
"""

import sys
from pathlib import Path

import numpy as np
import pandas as pd

from profile_dataset import DEFAULT_PATH, KW_TO_KWH, load

# A label marks the end of its interval, so 2013-2014 is (2013-01-01 00:00, 2015-01-01 00:00].
PERIOD_START = pd.Timestamp("2013-01-01 00:00")
PERIOD_END = pd.Timestamp("2015-01-01 00:00")
MAX_ZERO_RUN = 4  # 4 x 15 min = 1 hour
N_METERS = 50

OUTPUT_PATH = Path(__file__).resolve().parent.parent / "data" / "meters.csv"


def longest_zero_run(values):
    """Length of the longest run of consecutive zeros in a 1-D array."""
    # Pad with 0 so every run has a start (+1) and an end (-1) in the diff.
    is_zero = np.concatenate(([0], (values == 0).astype(int), [0]))
    edges = np.diff(is_zero)
    starts, ends = np.flatnonzero(edges == 1), np.flatnonzero(edges == -1)
    return int((ends - starts).max()) if len(starts) else 0


def main():
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_PATH
    if not path.exists():
        sys.exit(f"ERROR: {path} not found, run data/download.sh first")

    df = load(path)
    first_day = df.ne(0).idxmax().dt.normalize()
    period = df[(df.index > PERIOD_START) & (df.index <= PERIOD_END)]
    days = (PERIOD_END - PERIOD_START).days

    zero_run = period.apply(lambda col: longest_zero_run(col.to_numpy()))
    started_before = first_day < PERIOD_START
    eligible = started_before & (zero_run <= MAX_ZERO_RUN)

    print(f"period: {PERIOD_START} < label <= {PERIOD_END} ({len(period)} intervals, {days} days)")
    print(f"meters: {df.shape[1]}")
    print(f"  without data before {PERIOD_START.date()}: {int((~started_before).sum())}")
    print(f"  with a zero run longer than {MAX_ZERO_RUN} intervals: {int((started_before & ~eligible).sum())}")
    print(f"  eligible: {int(eligible.sum())}")

    chosen = eligible[eligible].index[:N_METERS]
    meters = pd.DataFrame({
        "meter_id": chosen,
        "first_day": first_day[chosen].dt.strftime("%Y-%m-%d").values,
        "avg_daily_kwh": (period[chosen].sum() * KW_TO_KWH / days).round(2).values,
    })
    meters.to_csv(OUTPUT_PATH, index=False, float_format="%.2f")

    print(f"chosen: {len(meters)} ({chosen[0]} ... {chosen[-1]})")
    print("avg_daily_kwh: " + ", ".join(
        f"{name} {value:.2f}" for name, value in meters["avg_daily_kwh"].describe()[["min", "50%", "mean", "max"]].items()
    ))
    print(f"written: {OUTPUT_PATH}")


if __name__ == "__main__":
    main()
