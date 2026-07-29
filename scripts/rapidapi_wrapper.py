"""
rapidapi_wrapper.py

Wrapper functions for the IRCTC1 API on RapidAPI (host: irctc1.p.rapidapi.com).
Used to enrich the bulk OGD schedule data with live/current information:
  - live_train_status(train_no)      - current running status of a train
  - pnr_status(pnr_number)           - booking/seat status for a PNR
  - trains_between_stations(...)     - trains running between two stations on a date

IMPORTANT: Free-tier RapidAPI plans have very limited monthly quotas (often
20-500 calls/month). Do NOT loop this over hundreds of trains without
checking your plan's limit first - you will burn your quota in one run.

Usage (manual test, one call each):
    python scripts/rapidapi_wrapper.py

Requires in .env:
    RAPIDAPI_KEY   - your key from RapidAPI (after subscribing to IRCTC1)
    RAPIDAPI_HOST  - irctc1.p.rapidapi.com
"""

import os
import sys
import json
from datetime import date
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

RAPIDAPI_KEY = os.getenv("RAPIDAPI_KEY")
RAPIDAPI_HOST = os.getenv("RAPIDAPI_HOST", "irctc1.p.rapidapi.com")
RAW_DATA_DIR = os.getenv("RAW_DATA_DIR", "./data/raw")

BASE_URL = f"https://{RAPIDAPI_HOST}"


def _headers() -> dict:
    return {
        "x-rapidapi-key": RAPIDAPI_KEY,
        "x-rapidapi-host": RAPIDAPI_HOST,
    }


def _get(path: str, params: dict) -> dict:
    """Make a single GET request. No retry loop here on purpose -
    with a tiny monthly quota, silently retrying could waste calls
    you can't get back. Fail loud instead."""
    url = f"{BASE_URL}{path}"
    response = requests.get(url, headers=_headers(), params=params, timeout=30)
    response.raise_for_status()
    return response.json()


def live_train_status(train_no: str, start_day: int = 0) -> dict:
    """Current running status of a train.
    start_day: 0 = today, 1 = yesterday, etc. (matches how the API expects it)"""
    return _get("/api/v1/liveTrainStatus", {"trainNo": train_no, "startDay": start_day})


def pnr_status(pnr_number: str) -> dict:
    """Booking/seat status for a given PNR number."""
    return _get("/api/v3/getPNRStatus", {"pnrNumber": pnr_number})


def trains_between_stations(from_station: str, to_station: str, journey_date: str) -> dict:
    """Trains running between two station codes on a given date (YYYY-MM-DD)."""
    return _get(
        "/api/v3/trainBetweenStations",
        {
            "fromStationCode": from_station,
            "toStationCode": to_station,
            "dateOfJourney": journey_date,
        },
    )


def _save_result(name: str, payload: dict):
    today = date.today().isoformat()
    out_dir = Path(RAW_DATA_DIR) / "api" / today
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"{name}.json"
    out_path.write_text(json.dumps(payload, indent=2))
    print(f"Saved to {out_path}")


if __name__ == "__main__":
    if not RAPIDAPI_KEY:
        print("ERROR: RAPIDAPI_KEY must be set in .env")
        sys.exit(1)

    # One manual test call per function - deliberately NOT looping over many
    # trains here, to avoid burning your free-tier quota by accident.
    print("Testing live_train_status for train 12951 (Mumbai Rajdhani)...")
    try:
        result = live_train_status("12951")
        print(json.dumps(result, indent=2)[:1000])
        _save_result("live_train_status_12951", result)
    except requests.exceptions.HTTPError as e:
        print(f"  failed: {e}")