from __future__ import annotations

import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.models import Variable
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
from airflow.sensors.filesystem import FileSensor

INPUT_DIR = os.getenv("INPUT_DIR", "/opt/airflow/data/input")
OUTPUT_PATH = os.getenv("OUTPUT_PATH", "/opt/airflow/data/output/processed_delta")
LAST_PROCESSED_FILE_VAR = "event_driven_last_processed_file"


def _pick_latest_unprocessed_file(**context) -> str:
    input_dir = Path(INPUT_DIR)
    if not input_dir.exists():
        raise FileNotFoundError(f"Input directory does not exist: {input_dir}")

    csv_files = sorted(input_dir.glob("*.csv"), key=lambda p: p.stat().st_mtime, reverse=True)
    if not csv_files:
        raise FileNotFoundError(f"No CSV files available in: {input_dir}")

    latest_file = str(csv_files[0])
    previous_file = Variable.get(LAST_PROCESSED_FILE_VAR, default_var="")

    if latest_file == previous_file:
        raise ValueError("No new file detected since last successful event-driven run")

    context["ti"].xcom_push(key="input_file", value=latest_file)
    return latest_file


def _mark_processed_file(**context) -> None:
    latest_file = context["ti"].xcom_pull(task_ids="pick_latest_unprocessed_file", key="input_file")
    if latest_file:
        Variable.set(LAST_PROCESSED_FILE_VAR, latest_file)


with DAG(
    dag_id="event_driven_spark_delta_pipeline",
    start_date=datetime(2024, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["spark", "delta", "event-driven"],
) as dag:
    wait_for_any_csv = FileSensor(
        task_id="wait_for_any_csv",
        fs_conn_id="fs_default",
        filepath=f"{INPUT_DIR}/*.csv",
        poke_interval=30,
        timeout=int(timedelta(hours=6).total_seconds()),
        mode="reschedule",
    )

    pick_latest_unprocessed_file = PythonOperator(
        task_id="pick_latest_unprocessed_file",
        python_callable=_pick_latest_unprocessed_file,
    )

    run_spark_job = BashOperator(
        task_id="run_spark_job",
        bash_command=(
            "spark-submit "
            "--master ${SPARK_MASTER_URL:-local[*]} "
            "--packages io.delta:delta-spark_2.12:3.2.0 "
            "/opt/airflow/spark/jobs/process_raw_to_delta.py "
            "--input '{{ ti.xcom_pull(task_ids=\"pick_latest_unprocessed_file\", key=\"input_file\") }}' "
            f"--output {OUTPUT_PATH} "
            "--mode append "
            "--app-name event-driven-delta-job"
        ),
    )

    mark_processed_file = PythonOperator(
        task_id="mark_processed_file",
        python_callable=_mark_processed_file,
    )

    wait_for_any_csv >> pick_latest_unprocessed_file >> run_spark_job >> mark_processed_file
