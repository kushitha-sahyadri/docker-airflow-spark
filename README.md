# End-to-End Data Engineering Pipeline (Spark + Airflow + Delta Lake)

This project implements a local data platform for the hackathon challenge using Docker, Apache Spark, Apache Airflow, and Delta Lake.

## What is included

- Dockerized local environment for Airflow + Spark cluster
- PySpark job that reads raw CSV data, transforms it, and writes Delta format
- Scheduled Airflow DAG (daily at 5:00 AM)
- Event-driven Airflow DAG that detects newly arrived files
- Sample input dataset and output folder structure

## Project Structure

- `docker-compose.yml` – orchestration for Airflow, Spark, and Postgres
- `docker/airflow/Dockerfile` – Airflow image with Java + PySpark + Delta
- `spark/jobs/process_raw_to_delta.py` – Spark transformation job
- `dags/scheduled_spark_delta_pipeline.py` – daily scheduled DAG
- `dags/event_driven_spark_delta_pipeline.py` – file-driven DAG with new-file detection
- `data/input/raw_customers.csv` – sample source dataset
- `data/output/processed_delta/` – Delta output target directory
- `docs/architecture.md` – architecture and workflow details

## Setup

### 1) Start services

```bash
docker compose up --build -d
```

### 2) Access UI endpoints

- Airflow UI: http://localhost:8080
  - Username: `admin`
  - Password: `admin`
- Spark Master UI: http://localhost:8081

### 3) Trigger DAGs

In Airflow UI, enable and run one of:

- `scheduled_spark_delta_pipeline`
- `event_driven_spark_delta_pipeline`

## Spark Transformations

The Spark job performs the following:

1. Reads CSV from input directory (or a single file path)
2. Removes duplicates
3. Handles missing values
   - drops rows missing required keys: `customer_id`, `name`
   - fills missing `email` with `unknown@example.com`
   - fills missing `country` with `UNKNOWN`
   - fills missing `spend` with `0.0`
4. Adds:
   - `processed_at` timestamp
   - `processed_date` (for partitioning)
5. Writes output as Delta table partitioned by `processed_date`
6. Enables schema merge (`mergeSchema=true`) for evolving input schemas

## DAG Behavior

- **Scheduled DAG**
  - Cron: `0 5 * * *` (daily 5:00 AM)
  - Processes all CSV files from the configured input directory.

- **Event-driven DAG**
  - Polls input directory for `*.csv`
  - Selects the latest CSV file
  - Skips reprocessing if it matches the last successfully processed file (tracked in Airflow Variable)

## Run Spark job manually (optional)

```bash
docker compose exec airflow-webserver spark-submit \
  --master ${SPARK_MASTER_URL:-local[*]} \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  /opt/airflow/spark/jobs/process_raw_to_delta.py \
  --input /opt/airflow/data/input/*.csv \
  --output /opt/airflow/data/output/processed_delta \
  --mode append
```

## Notes

- The event-driven DAG uses `FileSensor` + Airflow Variable state to simulate new-file event processing.
- Output is written under `data/output/processed_delta` in Delta Lake format.
