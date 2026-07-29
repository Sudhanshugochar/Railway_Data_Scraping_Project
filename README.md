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
