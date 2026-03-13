# Architecture and Execution Flow

## Components

1. **Apache Airflow**
   - Schedules and orchestrates the Spark pipeline.
   - Contains two DAGs:
     - `scheduled_spark_delta_pipeline` (daily 5:00 AM)
     - `event_driven_spark_delta_pipeline` (new-file detection from input directory)

2. **Apache Spark (Master + Worker)**
   - Runs distributed processing for data transformations.
   - Executes `process_raw_to_delta.py` via `spark-submit`.

3. **Delta Lake (Open Table Format)**
   - Stores transformed data with transaction logs and ACID semantics.
   - Table path: `/opt/airflow/data/output/processed_delta`.

4. **PostgreSQL**
   - Airflow metadata backend.

## Data Flow

1. Raw CSV data lands in `data/input/`.
2. Airflow triggers Spark job (schedule-based or event-based).
3. Spark reads CSV, deduplicates, handles nulls, and enriches records with processing metadata.
4. Result is written in Delta format to `data/output/processed_delta/` partitioned by `processed_date`.
5. Delta table can be consumed by downstream analytics jobs.

## Event-Driven Strategy

- `FileSensor` watches for `*.csv` under the input directory.
- A Python task picks the latest file by modified time.
- Another task persists the processed filename in an Airflow Variable.
- If no new file is found, the DAG fails fast to prevent duplicate reprocessing.

## Optional/Bonus Implemented

- **Schema Evolution support** via Delta `mergeSchema=true`.
- **Partitioning** by `processed_date`.
- **Basic data quality checks** by enforcing non-null business keys (`customer_id`, `name`).
