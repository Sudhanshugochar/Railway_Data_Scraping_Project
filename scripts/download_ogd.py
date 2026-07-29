"""
download_ogd.py

Downloads a bulk dataset from data.gov.in's OGD API and saves it as Parquet
in the local raw staging area (data/raw/ogd/<date>/).

Resilient to data.gov.in's known flakiness (timeouts, 502/503/504 errors):
  - Retries each page with backoff
  - Writes progress to a checkpoint file (.offset) so a crash/interrupt can resume
  - Appends fetched records to a .jsonl file incrementally (never loses progress)
  - Converts the complete .jsonl to Parquet only once everything is fetched

Usage:
    python scripts/download_ogd.py

Requires in .env:
    OGD_API_KEY      - your personal API key from data.gov.in "My Account"
    OGD_RESOURCE_ID  - resource_id shown on the dataset's "API" tab
"""

import os
import sys
import json
import time
from datetime import date
from pathlib import Path

import requests
import pandas as pd
from dotenv import load_dotenv

load_dotenv()

API_KEY = os.getenv("OGD_API_KEY")
RESOURCE_ID = os.getenv("OGD_RESOURCE_ID")
RAW_DATA_DIR = os.getenv("RAW_DATA_DIR", "./data/raw")

BASE_URL = "https://api.data.gov.in/resource/{resource_id}"
PAGE_SIZE = 50           # confirmed working via manual test
REQUEST_TIMEOUT = 90     # data.gov.in can be slow
MAX_RETRIES_PER_PAGE = 8
PAUSE_BETWEEN_PAGES = 3  # seconds, be gentle with their server
RETRYABLE_STATUS_CODES = {502, 503, 504}

# Checkpoint files live outside the dated folder so resuming works across a single run
CHECKPOINT_DIR = Path(RAW_DATA_DIR) / "ogd" / "_checkpoint"


def fetch_page(url: str, params: dict) -> dict:
    """Fetch a single page, retrying on timeout or 502/503/504 with backoff."""
    headers = {
        "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                      "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36",
        "Accept": "application/json",
    }
    last_error = None
    for attempt in range(1, MAX_RETRIES_PER_PAGE + 1):
        try:
            response = requests.get(url, params=params, headers=headers, timeout=REQUEST_TIMEOUT)
            if response.status_code in RETRYABLE_STATUS_CODES:
                raise requests.exceptions.HTTPError(
                    f"{response.status_code} server error", response=response
                )
            response.raise_for_status()
            return response.json()
        except (requests.exceptions.RequestException,) as e:
            if isinstance(e, requests.exceptions.HTTPError) and e.response is not None \
                    and e.response.status_code not in RETRYABLE_STATUS_CODES:
                raise  # non-retryable HTTP error (e.g. 401/403) - fail fast, don't waste time retrying
            last_error = e
            wait = min(attempt * 10, 60)
            print(f"    attempt {attempt}/{MAX_RETRIES_PER_PAGE} failed ({e}); retrying in {wait}s...")
            time.sleep(wait)
    raise last_error


def main():
    if not API_KEY or not RESOURCE_ID:
        print("ERROR: OGD_API_KEY and OGD_RESOURCE_ID must be set in .env")
        sys.exit(1)

    CHECKPOINT_DIR.mkdir(parents=True, exist_ok=True)
    offset_file = CHECKPOINT_DIR / f"{RESOURCE_ID}.offset"
    records_file = CHECKPOINT_DIR / f"{RESOURCE_ID}.jsonl"

    # Resume support: pick up where we left off if a previous run was interrupted
    offset = 0
    if offset_file.exists():
        offset = int(offset_file.read_text().strip() or 0)
        if offset > 0:
            print(f"Resuming from offset {offset} (previous run left off here)")

    url = BASE_URL.format(resource_id=RESOURCE_ID)
    total = None

    with open(records_file, "a", encoding="utf-8") as f:
        while True:
            params = {
                "api-key": API_KEY,
                "format": "json",
                "offset": offset,
                "limit": PAGE_SIZE,
            }
            print(f"Fetching offset {offset}...")
            payload = fetch_page(url, params)

            if total is None:
                total = int(payload.get("total", 0))
                print(f"Total records available: {total}")

            records = payload.get("records", [])
            if not records:
                print("No more records returned; stopping.")
                break

            for record in records:
                f.write(json.dumps(record) + "\n")
            f.flush()

            offset += len(records)
            offset_file.write_text(str(offset))
            print(f"  progress: {offset}/{total}")

            if offset >= total:
                break

            time.sleep(PAUSE_BETWEEN_PAGES)

    print(f"Fetch complete. {offset} records written to {records_file}")

    # Convert the complete jsonl to Parquet
    print("Converting to Parquet...")
    df = pd.read_json(records_file, lines=True)
    print(f"Loaded {len(df)} records. Columns: {list(df.columns)}")

    today = date.today().isoformat()
    out_dir = Path(RAW_DATA_DIR) / "ogd" / today
    out_dir.mkdir(parents=True, exist_ok=True)

    out_path = out_dir / f"ogd_{RESOURCE_ID}.parquet"
    df.to_parquet(out_path, index=False)
    print(f"Saved to {out_path}")

    # Clean up checkpoint files now that we've succeeded
    offset_file.unlink(missing_ok=True)
    records_file.unlink(missing_ok=True)
    print("Checkpoint cleared (run complete).")


if __name__ == "__main__":
    main()
