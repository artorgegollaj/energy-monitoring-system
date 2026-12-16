"""Downloads hourly historical weather for Lisbon from the Open-Meteo Archive API (task N2).

One request per year of the project period (2013-2014, see docs/dataset.md).
The raw JSON responses are saved as data/raw/weather_<year>.json, so the ETL
never depends on the network. At the end a completeness check prints the
expected and received hours, missing hours and null values.

Usage: python batch/fetch_weather.py
       FORCE=1 python batch/fetch_weather.py   (download again even if the files exist)
"""

import json
import os
import sys
import time
from pathlib import Path

import pandas as pd
import requests

# The archive endpoint serves past weather; the forecast endpoint would be wrong here.
URL = "https://archive-api.open-meteo.com/v1/archive"
LATITUDE, LONGITUDE = 38.72, -9.14  # Lisbon
VARIABLES = ["temperature_2m", "relative_humidity_2m", "shortwave_radiation"]
YEARS = [2013, 2014]

TIMEOUT_SECONDS = 30
MAX_ATTEMPTS = 3

RAW_DIR = Path(__file__).resolve().parent.parent / "data" / "raw"


def fetch_year(year):
    """Requests one year of hourly weather in UTC; retries with exponential backoff."""
    params = {
        "latitude": LATITUDE,
        "longitude": LONGITUDE,
        "start_date": f"{year}-01-01",
        "end_date": f"{year}-12-31",
        "hourly": ",".join(VARIABLES),
        "timezone": "UTC",
    }
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            response = requests.get(URL, params=params, timeout=TIMEOUT_SECONDS)
        except requests.RequestException as exc:  # timeout, DNS, connection refused, ...
            error = f"{type(exc).__name__}: {exc}"
        else:
            if response.status_code == 200:
                return response.json()
            error = f"HTTP {response.status_code}: {response.text[:200]}"
            # A 4xx (except 429 Too Many Requests) means a wrong request: retrying will not help.
            if response.status_code < 500 and response.status_code != 429:
                break
        if attempt < MAX_ATTEMPTS:
            delay = 2 ** attempt  # 2 s, then 4 s
            print(f"  attempt {attempt} failed ({error}), retrying in {delay} s")
            time.sleep(delay)
    raise RuntimeError(f"Open-Meteo request for {year} failed: {error}")


def check_completeness(year, data):
    """Prints expected vs received hours, missing hours and nulls; returns the number of problems."""
    expected = pd.date_range(f"{year}-01-01 00:00", f"{year}-12-31 23:00", freq="h")
    hourly = data["hourly"]
    received = pd.to_datetime(hourly["time"])
    missing = expected.difference(received)
    nulls = {name: sum(value is None for value in hourly[name]) for name in VARIABLES}

    print(f"{year}: expected hours {len(expected)}, received {len(received)}, missing {len(missing)}")
    if len(missing):
        print(f"  missing: {missing[0]} ... {missing[-1]}")
    print("  nulls: " + ", ".join(f"{name} {count}" for name, count in nulls.items()))
    return len(missing) + sum(nulls.values())


def main():
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    problems = 0
    for year in YEARS:
        path = RAW_DIR / f"weather_{year}.json"
        if path.exists() and os.environ.get("FORCE") != "1":
            print(f"Already present: {path} (set FORCE=1 to download again)")
            data = json.loads(path.read_text())
        else:
            print(f"Downloading {year}")
            try:
                data = fetch_year(year)
            except RuntimeError as exc:
                sys.exit(f"ERROR: {exc}")
            path.write_text(json.dumps(data))
            print(f"Saved: {path}")
        problems += check_completeness(year, data)

    print(f"grid point: latitude {data['latitude']}, longitude {data['longitude']}, elevation {data['elevation']} m")
    print("units: " + ", ".join(f"{name} {data['hourly_units'][name]}" for name in VARIABLES))
    print("completeness: OK, no gaps" if problems == 0 else f"completeness: {problems} gaps, see above")


if __name__ == "__main__":
    main()
