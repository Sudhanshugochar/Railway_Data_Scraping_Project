"""
ntes_scraper.py

Scrapes live running status from NTES (enquiry.indianrail.gov.in) using
Playwright, since the site is an Angular SPA - the data isn't present in
raw HTML, it's rendered client-side after search.

IMPORTANT: This site's markup can change without notice, and the exact
element selectors below are best-guess based on typical Angular Material
form patterns - they MUST be verified/adjusted against the live page.
See the "Finding the right selectors" instructions below the code.

Usage:
    python scripts/ntes_scraper.py --train-no 12951

Requires:
    pip install playwright --break-system-packages
    playwright install chromium
"""

import argparse
import json
import time
from datetime import date
from pathlib import Path

from playwright.sync_api import sync_playwright, TimeoutError as PWTimeout

NTES_URL = "https://enquiry.indianrail.gov.in/mntes/"
RAW_DATA_DIR = "./data/raw"
MAX_RETRIES = 3
PAUSE_BETWEEN_TRAINS = 5  # seconds - be gentle, this is a government site


def dump_html_for_inspection(page, train_no: str, out_path: str = "ntes_debug.html"):
    """One-off debug helper: search for a train, wait for real results to
    render, then save the full HTML so we can find exact selectors."""
    page.goto(NTES_URL, wait_until="networkidle", timeout=30000)
    page.fill("#trainNo", train_no)
    page.locator("span[onclick*='onTrainInputFind']").click()

    # Give the Angular app time to actually render results (not just the
    # static header) - wait for something that only appears after a real
    # search, like the station table area.
    page.wait_for_timeout(4000)

    html = page.content()
    Path(out_path).write_text(html, encoding="utf-8")
    print(f"Full page HTML saved to {out_path} ({len(html)} chars)")


import re
import pandas as pd


def load_pilot_train_numbers(n: int = 10) -> list:
    """Pull a sample of real train numbers from the already-fetched OGD
    dataset, so we're scraping trains we actually have schedule data for.
    Filtered to 5-digit numbers only, since Indian Railways' current
    numbering system uses 5 digits - the OGD 2017 snapshot includes some
    stale 3-digit codes that no longer exist in NTES."""
    ogd_dir = Path(RAW_DATA_DIR) / "ogd"
    parquet_files = list(ogd_dir.glob("*/*.parquet"))
    if not parquet_files:
        raise FileNotFoundError(
            "No OGD parquet file found - run download_ogd.py first, "
            "or pass --trains-file with an explicit list of train numbers."
        )
    df = pd.read_parquet(parquet_files[0], columns=["train_no"])
    unique_trains = df["train_no"].drop_duplicates().tolist()
    five_digit = [t for t in unique_trains if str(t).isdigit() and len(str(t)) == 5]
    return five_digit[:n]


def flatten_result_to_rows(result: dict) -> list:
    """Turn one train's scrape result into flat rows (one per stop),
    matching the OGD data's row-per-stop shape for consistency."""
    rows = []
    if result.get("status") == "no_results_found":
        return rows
    for stop in result.get("stops", []):
        row = {
            "train_no": result["train_no"],
            "train_name": result.get("train_name"),
            "scraped_at": result.get("scraped_at"),
            **stop,
        }
        rows.append(row)
    return rows


def run_batch(train_numbers: list, headed: bool = False):
    checkpoint_dir = Path(RAW_DATA_DIR) / "scrape" / "_checkpoint"
    checkpoint_dir.mkdir(parents=True, exist_ok=True)
    done_file = checkpoint_dir / "completed_trains.txt"
    rows_file = checkpoint_dir / "ntes_rows.jsonl"

    already_done = set()
    if done_file.exists():
        already_done = set(done_file.read_text().splitlines())
        if already_done:
            print(f"Resuming - {len(already_done)} trains already scraped this run.")

    remaining = [t for t in train_numbers if t not in already_done]
    print(f"{len(remaining)} trains left to scrape out of {len(train_numbers)} total.")

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=not headed)
        page = browser.new_page(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                       "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        )

        for i, train_no in enumerate(remaining, 1):
            print(f"[{i}/{len(remaining)}] Scraping train {train_no}...")
            try:
                result = scrape_train_status(page, str(train_no))
            except Exception as e:
                print(f"  failed with exception: {e}")
                continue

            rows = flatten_result_to_rows(result)
            with open(rows_file, "a", encoding="utf-8") as f:
                for row in rows:
                    f.write(json.dumps(row, default=str) + "\n")

            with open(done_file, "a", encoding="utf-8") as f:
                f.write(f"{train_no}\n")

            print(f"  got {len(rows)} stop records")
            time.sleep(PAUSE_BETWEEN_TRAINS)

        browser.close()

    # Convert accumulated rows to Parquet, matching OGD's format
    if rows_file.exists():
        df = pd.read_json(rows_file, lines=True)
        today = date.today().isoformat()
        out_dir = Path(RAW_DATA_DIR) / "scrape" / today
        out_dir.mkdir(parents=True, exist_ok=True)
        out_path = out_dir / "ntes_batch.parquet"
        df.to_parquet(out_path, index=False)
        print(f"\nBatch complete. {len(df)} stop records saved to {out_path}")


def parse_stop_row(row_text: str) -> dict:
    """Parse the linearized text of one .stopRow element into structured fields."""
    lines = [l.strip() for l in row_text.split("\n") if l.strip()]

    time_pattern = re.compile(r"^\d{2}:\d{2} \d{2}-\w{3}\*?$")
    status_pattern = re.compile(r"^(On Time|Delayed.*|Right Time|Cancelled.*|SRC|Yet to start.*)$", re.IGNORECASE)

    result = {
        "station_name": None,
        "station_code": None,
        "platform": None,
        "distance_km": None,
        "arrival_scheduled": None,
        "arrival_actual": None,
        "arrival_status": None,
        "departure_scheduled": None,
        "departure_actual": None,
        "departure_status": None,
    }

    # Station name is the first all-caps line that isn't a time/status/KMs line
    name_index = None
    for i, line in enumerate(lines):
        if (
            not time_pattern.match(line)
            and not status_pattern.match(line)
            and "KMs" not in line
            and line.isupper()
        ):
            result["station_name"] = line
            name_index = i
            break

    # The station code is on the line immediately after the name, e.g.
    # "BVI  PF 6*" or just "MMCT" for the source station with no platform.
    if name_index is not None and name_index + 1 < len(lines):
        code_line = lines[name_index + 1]
        if "KMs" not in code_line:
            first_token = code_line.split()[0] if code_line.split() else None
            result["station_code"] = first_token
            pf_match = re.search(r"PF\s*([\w*]+)", code_line)
            if pf_match:
                result["platform"] = pf_match.group(1)

    # Distance
    dist_match = re.search(r"(\d+)\s*KMs", row_text)
    if dist_match:
        result["distance_km"] = int(dist_match.group(1))

    # Times and statuses, in order of appearance
    times = [l for l in lines if time_pattern.match(l)]
    statuses = [l for l in lines if status_pattern.match(l) and l.upper() != "SRC"]

    if len(times) >= 4:
        result["arrival_scheduled"], result["arrival_actual"] = times[0], times[1]
        result["departure_scheduled"], result["departure_actual"] = times[2], times[3]
    elif len(times) == 2:
        result["departure_scheduled"], result["departure_actual"] = times[0], times[1]

    if len(statuses) >= 2:
        result["arrival_status"], result["departure_status"] = statuses[0], statuses[1]
    elif len(statuses) == 1:
        result["departure_status"] = statuses[0]

    return result


def wait_for_stop_rows(page, max_wait_seconds: int = 60, poll_interval: float = 2.0) -> bool:
    """Poll for .stopRow elements to appear, since this government site can
    be slow to render - a single hard timeout isn't reliable here.
    Prints progress so we can tell slowness apart from a search that never
    actually triggered."""
    waited = 0.0
    while waited < max_wait_seconds:
        count = page.locator(".stopRow").count()
        if count > 0:
            print(f"    found {count} stopRow elements after {waited:.0f}s")
            return True
        if waited > 0 and waited % 10 == 0:
            print(f"    still waiting... {waited:.0f}s elapsed, 0 rows so far")
        page.wait_for_timeout(int(poll_interval * 1000))
        waited += poll_interval
    return False


def scrape_train_status(page, train_no: str) -> dict:
    """Search for a train number on NTES (mobile version) and extract its
    full station-by-station running status."""
    page.goto(NTES_URL, wait_until="networkidle", timeout=30000)
    page.fill("#trainNo", train_no)
    page.wait_for_timeout(500)

    # Dismiss any autocomplete dropdown that might intercept the click
    page.keyboard.press("Escape")
    page.wait_for_timeout(300)

    page.locator("span[onclick*='onTrainInputFind']").click()

    if not wait_for_stop_rows(page, max_wait_seconds=30):
        # Fallback: maybe the click didn't register - try pressing Enter
        # on the input field as an alternate way to trigger the search.
        print("    click may not have registered, trying Enter key fallback...")
        page.focus("#trainNo")
        page.keyboard.press("Enter")
        if not wait_for_stop_rows(page, max_wait_seconds=30):
            debug_path = f"ntes_debug_failure_{train_no}.html"
            Path(debug_path).write_text(page.content(), encoding="utf-8")
            return {
                "train_no": train_no,
                "status": "no_results_found",
                "debug_html_saved_to": debug_path,
            }

    train_name = page.locator(".w3-panel.w3-round.w3-blue h3").last.text_content()

    row_elements = page.locator(".stopRow")
    count = row_elements.count()
    stops = []
    date_pattern = re.compile(r"(\d{2}-[A-Za-z]{3}-\d{4})")
    for i in range(count):
        row = row_elements.nth(i)
        row_text = row.inner_text()
        onclick_attr = row.get_attribute("onclick") or ""
        date_match = date_pattern.search(onclick_attr)
        stop = parse_stop_row(row_text)
        stop["run_start_date"] = date_match.group(1) if date_match else None
        stops.append(stop)

    return {
        "train_no": train_no,
        "train_name": train_name.strip() if train_name else None,
        "scraped_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "stops": stops,
    }


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--train-no", help="Single train number to check")
    parser.add_argument("--headed", action="store_true", help="Show the browser window (useful for first tests)")
    parser.add_argument("--dump-html", action="store_true", help="Save full rendered HTML instead of scraping, for selector discovery")
    parser.add_argument("--batch", action="store_true", help="Run over multiple trains sampled from the OGD dataset")
    parser.add_argument("--pilot-size", type=int, default=10, help="Number of trains to sample for --batch mode (default 10)")
    parser.add_argument("--trains-file", help="Path to a text file of train numbers (one per line) to use instead of sampling from OGD")
    args = parser.parse_args()

    if args.batch:
        if args.trains_file:
            train_numbers = [line.strip() for line in Path(args.trains_file).read_text().splitlines() if line.strip()]
        else:
            train_numbers = load_pilot_train_numbers(args.pilot_size)
        run_batch(train_numbers, headed=args.headed)
        return

    if not args.train_no:
        print("ERROR: provide --train-no for a single train, or --batch for multiple")
        sys.exit(1)

    with sync_playwright() as p:
        browser = p.chromium.launch(headless=not args.headed)
        page = browser.new_page(
            user_agent="Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
                       "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
        )

        if args.dump_html:
            dump_html_for_inspection(page, args.train_no)
            browser.close()
            return

        result = None
        for attempt in range(1, MAX_RETRIES + 1):
            try:
                result = scrape_train_status(page, args.train_no)
                break
            except Exception as e:
                print(f"  attempt {attempt}/{MAX_RETRIES} failed: {e}")
                time.sleep(5)

        browser.close()

    if result is None:
        print("All attempts failed.")
        return

    print(json.dumps(result, indent=2))

    today = date.today().isoformat()
    out_dir = Path(RAW_DATA_DIR) / "scrape" / today
    out_dir.mkdir(parents=True, exist_ok=True)
    out_path = out_dir / f"ntes_{args.train_no}.json"
    out_path.write_text(json.dumps(result, indent=2))
    print(f"Saved to {out_path}")


if __name__ == "__main__":
    main()