# Phase 3 — Gold Layer & Data Warehouse (Hive Star Schema)

This phase transforms the cleaned Silver layer trip data into a **dimensional Star Schema** stored as **external Snappy-compressed Parquet tables** in Apache Hive (`uber_dw` database), ready for analytical SQL queries and BI reporting.

## Contents

- [Gold_Layer.ipynb](./Gold_Layer.ipynb) — PySpark notebook (with Hive support enabled) that builds the dimension and fact tables, runs referential integrity checks, and writes external Hive tables.
- [analytics_queries.sql](./analytics_queries.sql) — Analytical Hive/Spark SQL queries against `uber_dw`.
- [hdfs_dfs_put_name.png](./hdfs_dfs_put_name.png) & [upload_parquet_files.jpeg](./upload_parquet_files.jpeg) — Screenshots showing HDFS file uploads.

## Star Schema Architecture (`uber_dw`)

All tables are saved as external Parquet tables (Snappy compression) under `hdfs:///gold_layer/data_source`.

```mermaid
erDiagram
    fact_trips {
        string trip_id PK
        bigint pickup_datetime_key FK
        bigint dropoff_datetime_key FK
        int pickup_location_id FK
        int dropoff_location_id FK
        int dispatch_base_id FK
        int flag_key FK
        double trip_miles
        bigint trip_time
        double base_passenger_fare
        double tolls
        double bcf
        double sales_tax
        double congestion_surcharge
        double airport_fee
        double tips
        double driver_pay
        double total_fare
        bigint total_duration_sec
        int year "Partition Key"
        int month "Partition Key"
        int day "Partition Key"
    }

    dim_datetime {
        bigint datetime_key PK
        date full_date
        int year
        int month
        int day
        int day_of_week
        int hour
        boolean is_weekend
        boolean is_peak_hour
    }

    dim_location {
        int location_id PK
        string borough
        string zone
        string service_zone
        string geo_hash
    }

    dim_trip_flags {
        int flag_key PK
        boolean shared_request_flag
        boolean shared_match_flag
        boolean access_a_ride_flag
        boolean wav_request_flag
        boolean wav_match_flag
        boolean was_on_scene_matched
    }

    dim_dispatch {
        int dispatch_base_id PK
        string license_num
        string dispatching_base_num
        string originating_base_num
    }

    dim_datetime ||--o{ fact_trips : "pickup_datetime_key"
    dim_datetime ||--o{ fact_trips : "dropoff_datetime_key"
    dim_location ||--o{ fact_trips : "pickup_location_id"
    dim_location ||--o{ fact_trips : "dropoff_location_id"
    dim_trip_flags ||--o{ fact_trips : "flag_key"
    dim_dispatch ||--o{ fact_trips : "dispatch_base_id"
```

## Table Details & Design Decisions

- **`fact_trips` (Partitioned by `year`, `month`, `day`)**:
  - Grain: One row per valid HVFHV trip.
  - Primary key `trip_id` is deterministically generated via `SHA-256` over `(license_num, pickup_datetime, pu_location_id, do_location_id)`.
- **`dim_datetime`**:
  - Pre-generated calendar spine at `(date, hour)` grain from `2020-01-01` to `2030-12-31` (`datetime_key = YYYYMMDDHH`), avoiding missing-date join issues when future months arrive.
  - Marks `is_weekend` (`day_of_week` in `{1, 7}`) and `is_peak_hour` (`hour` in `{7, 8, 9, 16, 17, 18, 19}`).
- **`dim_location`**:
  - Built by unioning distinct pickup and dropoff zone attributes (`location_id`, `borough`, `zone`, `service_zone`) with a `geo_hash` placeholder column.
- **`dim_trip_flags`**:
  - Junk dimension capturing distinct combinations of the 6 boolean trip flags (`shared_request_flag`, `shared_match_flag`, `access_a_ride_flag`, `wav_request_flag`, `wav_match_flag`, `was_on_scene_matched`).
- **`dim_dispatch`**:
  - Captures distinct `(license_num, dispatching_base_num, originating_base_num)` operator/base combinations.

## Data Quality & Referential Integrity

Before writing to Hive, `Gold_Layer.ipynb` executes `left_anti` joins to verify there are zero orphan keys between `fact_trips` and `dim_location` (both pickup and dropoff) as well as `dim_datetime`.

## Analytical Queries (`analytics_queries.sql`)

The included SQL script queries `uber_dw` for:
1. Trip volume, total revenue, and average fare by `day_of_week`.
2. Top 10 pickup `(borough, zone)` pairs by trip count and revenue.
3. Impact of `shared_request_flag` on average trip distance and fare.
4. Top 10 hours of the day by trip volume and revenue (with `is_peak_hour`).
5. Overall averages for `congestion_surcharge`, `tolls`, and `total_fare`.
6. Calendar coverage check across years in `dim_datetime`.
