#!/usr/bin/env bash
# Downloads the UCI ElectricityLoadDiagrams20112014 dataset into data/raw/ and extracts it.
# The dataset is NOT committed to Git (data/raw/ is in .gitignore).
#
# Usage: ./data/download.sh            (run from anywhere)
#        FORCE=1 ./data/download.sh    (download again even if the file already exists)
#
# Source:  https://archive.ics.uci.edu/dataset/321/electricityloaddiagrams20112014
# License: CC BY 4.0 (Trindade, A. (2015), https://doi.org/10.24432/C58C86)

set -euo pipefail

URL="https://archive.ics.uci.edu/static/public/321/electricityloaddiagrams20112014.zip"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
RAW_DIR="$SCRIPT_DIR/raw"
ZIP_FILE="$RAW_DIR/electricityloaddiagrams20112014.zip"
DATA_FILE="$RAW_DIR/LD2011_2014.txt"

for cmd in curl unzip; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "ERROR: '$cmd' is required but was not found" >&2
    exit 1
  fi
done

mkdir -p "$RAW_DIR"

if [ -f "$DATA_FILE" ] && [ "${FORCE:-0}" != "1" ]; then
  echo "Already present: $DATA_FILE (set FORCE=1 to download again)"
  exit 0
fi

echo "Downloading $URL"
# Download to a .part file first, so an interrupted download never looks complete.
# --fail: exit with an error on HTTP 4xx/5xx; --retry: retry on transient network errors.
curl --fail --location --retry 3 --retry-delay 5 --output "$ZIP_FILE.part" "$URL"
mv "$ZIP_FILE.part" "$ZIP_FILE"

echo "Extracting LD2011_2014.txt"
# Extract only the data file (the archive also contains a __MACOSX/ metadata folder).
unzip -o -q "$ZIP_FILE" LD2011_2014.txt -d "$RAW_DIR"

# Sanity check: the header must start with the first meter column.
if ! head -c 20 "$DATA_FILE" | grep -q '"MT_001"'; then
  echo "ERROR: $DATA_FILE does not look like the expected dataset" >&2
  exit 1
fi

echo "Done:"
ls -lh "$ZIP_FILE" "$DATA_FILE"
