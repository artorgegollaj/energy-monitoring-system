"""Profiles the raw UCI ElectricityLoadDiagrams20112014 file (task N1, step 2).

Prints the facts that docs/dataset.md documents: file size and format, volume,
period, missing/negative values, zeros before each meter started, meters that
stop early and the two daylight-saving (DST) anomalies.

Usage: python batch/profile_dataset.py [path]
       (default path: data/raw/LD2011_2014.txt, created by data/download.sh)
"""

import sys
from pathlib import Path

import pandas as pd

DEFAULT_PATH = Path(__file__).resolve().parent.parent / "data" / "raw" / "LD2011_2014.txt"

# Values are average kW over 15 minutes, so the energy of one interval is kW * 0.25 h.
KW_TO_KWH = 1 / 4


def load(path):
    """Reads the file: ';' separates columns, ',' is the decimal mark, column 0 is the timestamp."""
    return pd.read_csv(path, sep=";", decimal=",", index_col=0, parse_dates=True)


def last_sunday(year, month):
    """Date of the last Sunday of a month (the day Portugal changes the clock)."""
    last_day = pd.Timestamp(year, month, 1) + pd.offsets.MonthEnd(0)
    return last_day - pd.Timedelta(days=(last_day.weekday() - 6) % 7)


def dst_labels(day):
    """The four labels 01:00-01:45 that the clock change affects in this dataset."""
    return pd.date_range(day + pd.Timedelta(hours=1), periods=4, freq="15min")


def section(title):
    print(f"\n== {title}")


def main():
    path = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_PATH
    if not path.exists():
        sys.exit(f"ERROR: {path} not found, run data/download.sh first")

    section("File")
    print(f"path: {path}")
    print(f"size: {path.stat().st_size / 1e6:.1f} MB")
    with open(path, encoding="utf-8") as f:
        header, first_row = f.readline().rstrip(), f.readline().rstrip()
    print(f"header (start):    {header[:60]}...")
    print(f"first row (start): {first_row[:60]}...")
    print("separator: ';'   decimal mark: ','")

    df = load(path)

    section("Volume")
    print(f"rows (15-min intervals): {len(df)}")
    print(f"columns (meters): {df.shape[1]}  ({df.columns[0]} ... {df.columns[-1]})")
    print(f"values: {df.size}")
    print(f"column types: {sorted(set(df.dtypes.astype(str)))}")
    print(f"missing values (NaN): {int(df.isna().sum().sum())}")
    print(f"negative values: {int((df < 0).sum().sum())}")

    section("Period")
    steps = df.index.to_series().diff().dropna()
    print(f"first label: {df.index[0]}")
    print(f"last label:  {df.index[-1]}")
    print(f"step: {steps.mode()[0]}  (steps that differ: {int((steps != steps.mode()[0]).sum())})")
    print(f"values per day: {int(pd.Timedelta(days=1) / steps.mode()[0])}")
    print("a label marks the END of its interval (00:15 = 00:00-00:15)")

    section("Unit")
    print("values are average kW over 15 min -> kWh = kW / 4")
    sample = df.loc[df["MT_001"] > 0, "MT_001"].iloc[0]
    print(f"example: MT_001 first non-zero value {sample:.4f} kW -> {sample * KW_TO_KWH:.4f} kWh")

    section("Zeros before a meter started")
    nonzero = df.ne(0)
    print(f"meters that are never non-zero: {int((~nonzero.any()).sum())}")
    first_day = nonzero.idxmax()  # first label with a non-zero value, per meter
    leading_zeros = int((df.index.values[:, None] < first_day.values).sum())
    print(f"meters with data from the first day: {int((first_day.dt.normalize() == df.index[0].normalize()).sum())}")
    print("meters by year of their first non-zero value:")
    print(first_day.dt.year.value_counts().sort_index().to_string())
    print(f"meters with data before 2013-01-01: {int((first_day < '2013-01-01').sum())}")
    print(f"zero values before the meter started: {leading_zeros} ({leading_zeros / df.size:.1%} of all values)")

    section("Meters that stop early")
    last_day = nonzero[::-1].idxmax()  # last label with a non-zero value, per meter
    stopped = last_day[last_day < df.index[-1] - pd.Timedelta(days=1)]
    print(f"meters whose last non-zero value is more than 1 day before the end: {len(stopped)}")
    for meter, ts in stopped.items():
        print(f"  {meter}: last non-zero value at {ts}")

    section("Daylight saving time (labels 01:00-01:45 on the last Sunday)")
    print("ratio = sum of those 4 labels / sum of the same labels 7 days earlier (active meters)")
    for year in sorted(set(df.index.year)):
        for month, name in [(3, "March  "), (10, "October")]:
            day = last_sunday(year, month)
            labels, week_before = dst_labels(day), dst_labels(day - pd.Timedelta(days=7))
            if labels[-1] > df.index[-1]:
                continue
            active = (first_day < week_before[0]) & (last_day > labels[-1])
            values = df.loc[labels, active]
            ratio = values.sum().sum() / df.loc[week_before, active].sum().sum()
            line = f"{name} {day.date()}: active meters {int(active.sum())}, ratio {ratio:.3f}"
            if month == 3:
                all_zero = int((values == 0).all().sum())
                line += f", meters with all 4 values zero {all_zero}, non-zero {int(active.sum()) - all_zero}"
            print(line)


if __name__ == "__main__":
    main()
