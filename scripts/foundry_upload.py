"""
foundry_upload.py

Uploads a local file (typically Parquet) into a Foundry dataset using
Foundry's REST API directly - no extra SDK dependency needed.

Usage:
    python scripts/foundry_upload.py --dataset-rid ri.foundry.main.dataset.xxxx \
        --local-file data/raw/ogd/2026-07-05/ogd_xxx.parquet \
        --dataset-path raw/ogd_schedules.parquet

Requires in .env:
    FOUNDRY_HOSTNAME  - e.g. emporifyxai.euw-3.palantirfoundry.co.uk
    FOUNDRY_TOKEN     - your personal Foundry API token
"""

import os
import sys
import argparse
from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv()

FOUNDRY_HOSTNAME = os.getenv("FOUNDRY_HOSTNAME")
FOUNDRY_TOKEN = os.getenv("FOUNDRY_TOKEN")


def upload_file(dataset_rid: str, local_file: str, dataset_path: str, branch: str = "master",
                 transaction_type: str = "SNAPSHOT"):
    if not FOUNDRY_HOSTNAME or not FOUNDRY_TOKEN:
        print("ERROR: FOUNDRY_HOSTNAME and FOUNDRY_TOKEN must be set in .env")
        sys.exit(1)

    local_path = Path(local_file)
    if not local_path.exists():
        print(f"ERROR: local file not found: {local_file}")
        sys.exit(1)

    url = f"https://{FOUNDRY_HOSTNAME}/api/v1/datasets/{dataset_rid}/files:upload"
    params = {
        "filePath": dataset_path,
        "branchId": branch,
        "transactionType": transaction_type,
    }
    headers = {
        "Content-Type": "application/octet-stream",
        "Authorization": f"Bearer {FOUNDRY_TOKEN}",
    }

    print(f"Uploading {local_file} -> dataset {dataset_rid} at path '{dataset_path}'...")
    with open(local_path, "rb") as f:
        response = requests.post(url, params=params, headers=headers, data=f, timeout=120)

    if response.status_code in (200, 201):
        print("Upload successful.")
    else:
        print(f"Upload FAILED: {response.status_code} - {response.text}")
        sys.exit(1)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--dataset-rid", required=True, help="Full Foundry dataset RID (ri.foundry.main.dataset.xxxx)")
    parser.add_argument("--local-file", required=True, help="Path to the local file to upload")
    parser.add_argument("--dataset-path", required=True, help="Destination path within the dataset (e.g. raw/data.parquet)")
    parser.add_argument("--branch", default="master")
    parser.add_argument("--transaction-type", default="SNAPSHOT", choices=["SNAPSHOT", "APPEND", "UPDATE", "DELETE"])
    args = parser.parse_args()

    upload_file(args.dataset_rid, args.local_file, args.dataset_path, args.branch, args.transaction_type)