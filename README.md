# Indian Railway Data Engineering Pipeline

An end-to-end data engineering pipeline for Indian Railway data — combining
bulk historical schedules, live web-scraped running status, and a
third-party API, orchestrated with Apache Airflow and processed in
Palantir Foundry.

## What this project does

- Ingests train schedule data from **data.gov.in** (186K+ historical records)
- Scrapes **live station-by-station running status** from Indian Railways'
  NTES system using Playwright (handles JS-rendered pages, retries,
  checkpointing for resumable long-running jobs)
- Enriches with live status via a **RapidAPI** integration (used sparingly
  due to tight quota limits)
- Orchestrates all ingestion with a **Dockerized Apache Airflow** pipeline,
  scheduled daily
- Automatically pushes raw data into **Palantir Foundry** via its REST API
- Cleans, joins, and analyzes the data in Foundry using **PySpark
  transforms**, surfacing real delay/reliability insights

## Pipeline architecture (as implemented)

```mermaid
flowchart TD
    A[Web scraping<br/>NTES via Playwright]
    B[Open govt data<br/>data.gov.in API]
    C[RapidAPI<br/>very limited quota]
    D[Airflow DAG<br/>daily scheduled ingestion]
    E[OGD raw<br/>186k schedule records]
    F[NTES raw<br/>scraped running status]
    G[Foundry ingestion<br/>REST API upload]
    H[Clean and merge<br/>PySpark, join on train+station]
    I[Curated table<br/>railway_transform_data]
    J[Analytics<br/>delay stats by station and train]
    K[Dashboard<br/>Workshop - in progress]

    A --> D
    B --> D
    C --> D
    D --> E
    D --> F
    E --> G
    F --> G
    G --> H
    H --> I
    I --> J
    I --> K

    classDef source fill:#F0997B,stroke:#993C1D,color:#4A1B0C
    classDef process fill:#EF9F27,stroke:#854F0B,color:#412402
    classDef curated fill:#5DCAA5,stroke:#0F6E56,color:#04342C
    classDef output fill:#AFA9EC,stroke:#534AB7,color:#26215C

    class A,B,C source
    class D,E,F,G,H process
    class I curated
    class J,K output
```

## Data model

```mermaid
erDiagram
  OGD_RAW ||--o{ RAILWAY_TRANSFORM_DATA : "joined on train_no station_code"
  NTES_RAW ||--o{ RAILWAY_TRANSFORM_DATA : "joined on train_no station_code"
  RAILWAY_TRANSFORM_DATA ||--o{ DELAY_STATS_BY_STATION : "grouped by station_code"
  RAILWAY_TRANSFORM_DATA ||--o{ DELAY_STATS_BY_TRAIN : "grouped by train_no"

  OGD_RAW {
    string train_no PK
    string station_code PK
    int seq
    string train_name
    string station_name
    string arrival_time
    string departure_time
    int distance
    string source_station
    string destination_station
  }

  NTES_RAW {
    string train_no PK
    string station_code PK
    string run_start_date PK
    string train_name
    long scraped_at
    string station_name
    string platform
    double distance_km
    string arrival_scheduled
    string arrival_actual
    string arrival_status
    string departure_scheduled
    string departure_actual
    string departure_status
  }

  RAILWAY_TRANSFORM_DATA {
    string train_no FK
    string station_code FK
    string run_start_date PK
    string train_name
    string station_name
    string platform
    double distance_km
    timestamp arrival_scheduled_ts
    timestamp arrival_actual_ts
    double arrival_delay_min
    string arrival_status_clean
    timestamp departure_scheduled_ts
    timestamp departure_actual_ts
    double departure_delay_min
    string departure_status_clean
    int seq
    string source_station
    string destination_station
  }

  DELAY_STATS_BY_STATION {
    string station_code FK
    string station_name
    long num_observations
    double avg_arrival_delay_min
    double max_arrival_delay_min
    double min_arrival_delay_min
    double on_time_pct
  }

  DELAY_STATS_BY_TRAIN {
    string train_no FK
    string train_name
    long num_observations
    long num_journeys_observed
    double avg_arrival_delay_min
    double max_arrival_delay_min
    double on_time_pct
  }
```

## Key findings

Summary of insights from the delay analytics built on top of the cleaned
OGD + NTES merged dataset (~3,349 station-stop observations across 36
trains, scraped over 5 journey dates in July 2026).

### 1. Train 10103/10104 (Mandovi Express) is chronically unreliable
- Average arrival delay: **164.8 minutes** (10103) and **87.2 minutes** (10104)
- On-time rate: only **~20%** across 84-88 observed stops
- Worst single delay observed: **450 minutes** (7.5 hours)
- Consistent across all 5 observed journey dates, not a one-off event

### 2. Delays cluster geographically on the Konkan Railway route
- The stations with the highest average delay — **Pernem (121.1 min),
  Thivim (119.6 min), Sawantwadi Road (112.3 min), Karmali (111.7 min)** —
  are all on the same coastal Konkan Railway corridor
- Suggests a route-level or regional operational issue rather than delays
  being randomly distributed across the network

### 3. Reliability varies widely by train
- Best-performing trains in the sample (Konark Express, Chalukya Express,
  Coimbatore trains) show on-time rates of **40-54%**
- Worst-performing trains (Mandovi Express, DR-SNSI Via DDC) show on-time
  rates as low as **0-21%**
- A ~2-3x spread in reliability, even within a small sample, indicates
  real, structural differences rather than noise

### Caveats
- Sample size is modest (36 trains, 5 dates) — findings are indicative,
  not statistically definitive
- OGD schedule data is a **2017 snapshot**; ~25% of scraped live-status
  rows had no matching OGD entry, likely due to trains renumbered or
  discontinued since then
- "Delay" is measured against NTES's own scheduled time, reflecting
  real-time operational delay rather than long-term schedule drift

## Tech stack

Python · Apache Airflow · Docker · Playwright · Palantir Foundry (PySpark
transforms, REST API) · Pandas · Parquet

## Project structure

```
railway-de-project/
├── dags/                  Airflow DAG (raw_ingestion_dag.py)
├── scripts/                OGD downloader, NTES scraper, RapidAPI wrapper, Foundry upload
├── foundry_transforms/     PySpark cleaning/merge/analytics transforms (see note below)
├── data/raw/               Local Parquet staging before Foundry upload
├── docker-compose.yaml     Airflow + Postgres, custom image with Playwright
├── Dockerfile              Extends apache/airflow with project dependencies
└── requirements.txt
```

### Foundry transforms

The `foundry_transforms/` folder contains the PySpark transforms that ran
inside Palantir Foundry's Code Repository (not part of the local Airflow
pipeline). They depend on Foundry's `transforms.api` SDK and are included
here for reference/review — they aren't meant to be run standalone outside
a Foundry environment.

## Data sources

| Source | What it provides | Volume |
|---|---|---|
| [data.gov.in](https://data.gov.in) OGD API | Bulk historical train schedules (2017 snapshot) | 186,124 records |
| NTES (`enquiry.indianrail.gov.in/mntes`) | Live station-by-station running status, scraped via Playwright | 3,361+ stop records |
| RapidAPI (IRCTC1) | Live train status enrichment | Quota-limited, used sparingly |

## Running the pipeline

```powershell
docker compose up airflow-init
docker compose up -d
```

Then trigger `raw_ingestion_dag` from the Airflow UI at `localhost:8080`
(login: `admin` / `admin`). The DAG fetches OGD schedules, scrapes NTES
running status for a sample of trains, and pushes both into Foundry.

## Status

- ✅ Data ingestion (OGD, NTES, RapidAPI)
- ✅ Airflow orchestration
- ✅ Foundry ingestion
- ✅ Cleaning and merging (PySpark)
- ✅ Delay analytics
- 🚧 Dashboard (Foundry Workshop) — in progress
