# Indian Railway Data Engineering Project

This repository contains an end-to-end data pipeline for collecting Indian railway schedule and running-status data, transforming it into curated analytics tables, and preparing it for downstream ingestion and dashboarding.

## Project goals

- Ingest railway schedules from the Open Government Data API
- Scrape real-time status from NTES
- Orchestrate the workflow with Airflow
- Upload raw and transformed data to Foundry-compatible destinations
- Produce delay insights by station and train

## Repository structure

```text
dags/                Airflow DAGs
scripts/             Data ingestion and scraping utilities
foundry_transforms/  Transform scripts for curated outputs
data/raw/            Raw staging data for OGD, NTES, and API sources
sql/                 SQL notes and schema-related assets
```

## Setup checklist

1. Confirm your existing Airflow and Docker setup still runs correctly.
   ```powershell
   docker ps
   docker compose up -d
   ```

2. Copy this project folder alongside your existing DAG projects, or place it in your preferred Airflow workspace.

3. Create a local environment file.
   ```powershell
   copy .env.example .env
   ```
   Fill in the required API and token values for the services you plan to use.

4. Install dependencies.
   ```powershell
   python -m pip install -r requirements.txt
   ```

5. Confirm access to any downstream systems such as Foundry before enabling uploads.

## Pipeline architecture

```mermaid
flowchart TD
    A[Web scraping<br/>NTES via Playwright]
    B[Open government data<br/>data.gov.in API]
    C[RapidAPI<br/>limited quota]
    D[Airflow DAG<br/>daily scheduled ingestion]
    E[OGD raw<br/>schedule records]
    F[NTES raw<br/>running status]
    G[Foundry ingestion<br/>REST API upload]
    H[Clean and merge<br/>PySpark, join on train+station]
    I[Curated table<br/>railway_transform_data]
    J[Analytics<br/>delay stats by station and train]
    K[Dashboard<br/>in progress]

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

