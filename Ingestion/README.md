# Phase 1 — Data Ingestion (Apache NiFi & HDFS)

This folder contains the **Apache NiFi** flow definitions responsible for ingesting the raw NYC TLC datasets from local landing directories, validating incoming files, routing invalid records/files to an error path, and persisting valid Parquet datasets into **HDFS** (Bronze Layer).

## Contents

- `NiFi_Flow.json` — Exported NiFi flow definition (JSON format).
- `NYC_TLC.xml` — Exported NiFi template (XML format).

## Source Datasets

| Dataset | File | HDFS Target Path | Description |
| :--- | :--- | :--- | :--- |
| **HVFHV Trip Data** | `fhvhv_tripdata_2024-01-snappy.parquet` | `hdfs:///tlc/raw/hvfhv` | NYC TLC High-Volume For-Hire Vehicle trips (~19.66M rows, 24 columns) |
| **Taxi Zones (Attributes & Geometry)** | `taxi_zones.parquet` / zone lookup parquet | `hdfs:///tlc/raw/zones` | NYC TLC taxi zone attributes (265 rows) and polygon geometries (263 rows) |

## NiFi Flow Pipeline

The ingestion flow uses the following processors:

1. **`GetFile`** — Polls the local input directory for incoming NYC TLC trip and zone files.
2. **`validateFile` / `RouteOnAttribute` / `RouteValid`** — Inspects FlowFile attributes (such as file naming/format checks) to separate trip files, zone reference files, and invalid/unexpected files.
3. **`PutHDFS`** — Writes validated HVFHV trip Parquet files to `hdfs:///tlc/raw/hvfhv`.
4. **`PutHDFS-Zones`** — Writes validated taxi zone files to `hdfs:///tlc/raw/zones`.
5. **`PutHDFS-Errors` & `LogAttribute`** — Captures rejected/unmatched FlowFiles, logs their attributes for diagnostics, and routes them to an HDFS error directory.

## How to Import into Apache NiFi

1. Start your Hadoop/HDFS cluster and Apache NiFi service.
2. Ensure the target HDFS directories exist and have appropriate permissions:
   ```bash
   hdfs dfs -mkdir -p /tlc/raw/hvfhv /tlc/raw/zones
   ```
3. In the NiFi UI:
   - **JSON flow:** Drag a new **Process Group** onto the canvas and import `NiFi_Flow.json` (or upload via **Upload Flow Definition**).
   - **XML template:** Click **Upload Template** in the NiFi toolbar, select `NYC_TLC.xml`, and drag the template onto the canvas.
4. Update the `GetFile` input directory and `PutHDFS` Hadoop configuration paths (`core-site.xml`, `hdfs-site.xml`) to match your environment, then start the processors.
