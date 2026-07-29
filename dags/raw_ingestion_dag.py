"""
raw_ingestion_dag.py

Orchestrates the raw data pipeline for the railway project:
  1. OGD bulk schedule download -> push resulting Parquet to Foundry
  2. NTES live running-status batch scrape -> push resulting Parquet to Foundry

RapidAPI is NOT scheduled here - its quota is too limited for automated
daily runs. Use it manually/sparingly for enrichment.

Place this file in your Airflow dags/ folder.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator

default_args = {
    "owner": "sudhanshu",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

# Fill in your real dataset RIDs from Foundry here
OGD_DATASET_RID = "ri.foundry.main.dataset.f6202718-4125-4034-8d91-9abb0083120d"
NTES_DATASET_RID = "ri.foundry.main.dataset.f749cb59-d6e5-4887-a403-cf73668c34d9"

with DAG(
    dag_id="raw_ingestion_dag",
    default_args=default_args,
    description="Ingest OGD bulk data and NTES live status for the railway project",
    schedule_interval="@daily",
    start_date=datetime(2026, 7, 1),
    catchup=False,
    tags=["railway", "raw-ingestion"],
) as dag:

    fetch_ogd = BashOperator(
        task_id="fetch_ogd_schedules",
        bash_command="cd /opt/airflow && python scripts/download_ogd.py",
    )

    push_ogd_to_foundry = BashOperator(
        task_id="push_ogd_to_foundry",
        bash_command=(
            "cd /opt/airflow && "
            "LATEST_FILE=$(find data/raw/ogd -name '*.parquet' -not -path '*/_checkpoint/*' | sort | tail -1) && "
            f"python scripts/foundry_upload.py --dataset-rid {OGD_DATASET_RID} "
            "--local-file \"$LATEST_FILE\" --dataset-path raw/ogd_schedules.parquet"
        ),
    )

    scrape_ntes = BashOperator(
        task_id="scrape_ntes_status",
        bash_command="cd /opt/airflow && python scripts/ntes_scraper.py --batch --pilot-size 50",
    )

    push_ntes_to_foundry = BashOperator(
        task_id="push_ntes_to_foundry",
        bash_command=(
            "cd /opt/airflow && "
            "LATEST_FILE=$(find data/raw/scrape -name 'ntes_batch.parquet' | sort | tail -1) && "
            f"python scripts/foundry_upload.py --dataset-rid {NTES_DATASET_RID} "
            "--local-file \"$LATEST_FILE\" --dataset-path raw/ntes_running_status.parquet"
        ),
    )

    # Each source's fetch/scrape must finish before its own Foundry push runs.
    # The two source pipelines are independent of each other.
    fetch_ogd >> push_ogd_to_foundry
    scrape_ntes >> push_ntes_to_foundry