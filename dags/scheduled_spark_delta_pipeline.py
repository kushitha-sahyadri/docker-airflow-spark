from __future__ import annotations

import os
from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

INPUT_DIR = os.getenv("INPUT_DIR", "/opt/airflow/data/input")
OUTPUT_PATH = os.getenv("OUTPUT_PATH", "/opt/airflow/data/output/processed_delta")

SPARK_SUBMIT_CMD = f"""
spark-submit \
  --master ${{SPARK_MASTER_URL:-local[*]}} \
  --packages io.delta:delta-spark_2.12:3.2.0 \
  /opt/airflow/spark/jobs/process_raw_to_delta.py \
  --input {INPUT_DIR}/*.csv \
  --output {OUTPUT_PATH} \
  --mode append \
  --app-name scheduled-delta-job
""".strip()

with DAG(
    dag_id="scheduled_spark_delta_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="0 5 * * *",
    catchup=False,
    tags=["spark", "delta", "scheduled"],
) as dag:
    run_spark_job = BashOperator(
        task_id="run_spark_job",
        bash_command=SPARK_SUBMIT_CMD,
    )

    run_spark_job
