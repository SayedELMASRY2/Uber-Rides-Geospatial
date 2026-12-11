# Uber Rides Geospatial Processing & Data Warehouse (NYC TLC HVFHV)

An end-to-end **Big Data Engineering & Geospatial Processing** pipeline built on **NYC TLC High-Volume For-Hire Vehicle (HVFHV)** trip records (**19,663,930 trips** from January 2024) and NYC Taxi Zone shapefiles, developed as part of the **Samsung Innovation Campus (SIC — BD801)** Big Data track.

The project implements a **Medallion Architecture (Bronze → Silver → Gold)** using **Apache NiFi**, **HDFS**, **PySpark**, **Geospatial Indexing (Uber H3 & Geohash)**, and **Apache Hive** Star Schema modeling.

---

## Architecture Overview

```mermaid
flowchart LR
    A["NYC TLC Raw Data<br/>(HVFHV Parquet & Taxi Zones)"] --> B["Phase 1: Ingestion<br/>Apache NiFi"]
    B --> C["Bronze Layer (HDFS)<br/>hdfs:///tlc/raw/hvfhv<br/>hdfs:///tlc/raw/zones"]
    C --> D["Phase 2: PySpark ETL<br/>Cleansing & Validation"]
    D --> E["Silver Clean & Rejects<br/>trip_clean_data / trip_rejected_data"]
    E --> F["Phase 2b: Geospatial Engine<br/>EPSG:2263 -> EPSG:4326<br/>H3 Res 8 & Geohash-6"]
    F --> G["Enriched Silver<br/>staging_rides_geo<br/>(Partitioned: year/month/day)"]
    G --> H["Phase 3: Gold Layer<br/>Hive Star Schema (uber_dw)"]
    H --> I["SQL Analytics<br/>analytics_queries.sql"]
```

---

## Tech Stack

| Layer | Technologies |
| :--- | :--- |
| **Ingestion (Bronze)** | Apache NiFi (`GetFile`, `RouteOnAttribute`, `PutHDFS`), Hadoop HDFS |
| **Processing & ETL (Silver)** | Apache Spark / PySpark, Spark SQL, Snappy-compressed Parquet |
| **Geospatial Indexing** | GeoPandas, Shapely (WKB/WKT), Uber H3 (Resolution 8), PyGeohash (Precision 6) |
| **Data Warehouse (Gold)** | Apache Hive External Tables (`uber_dw`), Star Schema, Spark SQL |
| **Exploration & Dev** | Jupyter Notebooks, Pandas, PyArrow |

---

## Repository Structure

```text
.
├── Ingestion/
│   ├── README.md                        # Phase 1 documentation (NiFi -> HDFS)
│   ├── NiFi_Flow.json                   # Apache NiFi flow definition
│   └── NYC_TLC.xml                      # Apache NiFi XML template
├── Transformation/
│   ├── readme.md                        # Phase 2 & Geospatial technical documentation
│   └── notebooks/
│       ├── Snappy Format.ipynb          # Snappy Parquet inspection
│       ├── TLC_EDA.ipynb                # Exploratory Data Analysis on 19.6M rows
│       ├── TLC_Transformations.ipynb    # Silver ETL: cleansing, dedup, rejects & broadcast joins
│       └── geospatial_silver.ipynb      # Coordinate reprojection, H3/Geohash & velocity features
├── Phase3/
│   ├── README.md                        # Phase 3 Star Schema ERD & table documentation
│   ├── Gold_Layer.ipynb                 # Builds Hive Star Schema (Fact_Trips + 4 dimensions)
│   ├── analytics_queries.sql            # Analytical SQL queries on uber_dw
│   ├── hdfs_dfs_put_name.png            # HDFS upload verification screenshot
│   └── upload_parquet_files.jpeg        # Parquet upload screenshot
├── .gitignore
├── requirements.txt
├── LICENSE
└── README.md
```

---

## Key Engineering Highlights

- **Zero-Shuffle Broadcast Joins**: Both taxi zone attributes (265 rows) and precomputed geospatial lookup keys (263 zone polygons) are joined onto trip records using `F.broadcast()`, eliminating cluster-wide shuffles across ~20M rows.
- **Precomputed Spatial Indexing (No Row-Level UDFs)**: Reprojects NYC Taxi Zone polygons from **NY State Plane (`EPSG:2263`)** to **WGS84 (`EPSG:4326`)**, extracts centroids, and precomputes **Uber H3 (Resolution 8)** and **Geohash (Precision 6)** keys in memory before joining.
- **Data Quality & Reject Auditing**:
  - Two-stage deduplication (exact-row + window dedup on business keys).
  - Separates invalid records into an audit trail (`trip_rejected_data`) rather than silently dropping them.
  - Flags velocity anomalies (`avg_speed_mph > 120` via `is_speed_anomaly`).
  - Left-anti join referential integrity checks in both Silver and Gold layers.
- **Performance & Storage Optimization**:
  - **Adaptive Query Execution (AQE)** enabled (`spark.sql.adaptive.enabled=true`).
  - **Snappy-compressed Parquet** partitioned by `year` / `month` / `day` for query partition pruning.
- **Dimensional Modeling (`uber_dw`)**:
  - External Hive tables: `Fact_Trips`, `dim_datetime` (2020–2030 hourly spine), `dim_location`, `dim_trip_flags` (junk dimension), and `dim_dispatch`.

---

## Setup & Execution

### 1. Environment Setup

Install the Python dependencies (requires a working Apache Spark / Hadoop environment with HDFS & Hive configured for cluster runs):

```bash
pip install -r requirements.txt
```

### 2. Pipeline Execution Order

1. **Phase 1 — Ingestion**: Import [Ingestion/NiFi_Flow.json](./Ingestion/NiFi_Flow.json) or [Ingestion/NYC_TLC.xml](./Ingestion/NYC_TLC.xml) into Apache NiFi to land raw Parquet files in HDFS (`hdfs:///tlc/raw/hvfhv` and `hdfs:///tlc/raw/zones`). See [Ingestion/README.md](./Ingestion/README.md).
2. **Phase 2 — Silver Transformations & Geospatial**:
   - Run [Transformation/notebooks/TLC_EDA.ipynb](./Transformation/notebooks/TLC_EDA.ipynb) to inspect raw distributions.
   - Run [Transformation/notebooks/TLC_Transformations.ipynb](./Transformation/notebooks/TLC_Transformations.ipynb) to produce clean & rejected Silver datasets.
   - Run [Transformation/notebooks/geospatial_silver.ipynb](./Transformation/notebooks/geospatial_silver.ipynb) to generate `staging_rides_geo`.
   - *(Note: `TLC_Transformations.ipynb` includes a `DEV_MODE = True` / `DEV_SAMPLE_SIZE = 500_000` toggle for fast local testing; set `DEV_MODE = False` for full ~19.6M-row runs.)*
   - See [Transformation/readme.md](./Transformation/readme.md).
3. **Phase 3 — Gold Layer & Analytics**:
   - Run [Phase3/Gold_Layer.ipynb](./Phase3/Gold_Layer.ipynb) (verify `SILVER_PATH` matches your environment) to populate the `uber_dw` external Hive tables.
   - Run queries in [Phase3/analytics_queries.sql](./Phase3/analytics_queries.sql). See [Phase3/README.md](./Phase3/README.md).

---

## References

- Project Design Document: [Google Docs](https://docs.google.com/document/d/1azCMus8BOY7z71Qm7sfc00BUjrMYcFBrKfFwPy2eRXo/)
- Dataset Source: [NYC Taxi & Limousine Commission (TLC) Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page)
