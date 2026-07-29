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
