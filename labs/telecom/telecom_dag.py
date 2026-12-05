"""Airflow local dag.test integration; no scheduler or credentials."""

from datetime import datetime, timedelta, timezone
import os, subprocess
from pathlib import Path
from airflow import DAG
from airflow.operators.python import PythonOperator

BASE = Path(__file__).resolve().parent


def run(stage):
    subprocess.run(
        [
            os.environ["TELECOM_PYTHON"],
            str(BASE / "e2e_telecom.py"),
            stage,
            os.environ["TELECOM_OUTPUT"],
            "--rows",
            os.environ.get("TELECOM_ROWS", "100000"),
        ],
        check=True,
        cwd=BASE,
    )


with DAG(
    "synthetic_telecom_kafka_spark",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    default_args={"retries": 0, "execution_timeout": timedelta(minutes=10)},
    max_active_runs=1,
) as dag:
    prepare = PythonOperator(task_id="produce_synthetic", python_callable=run, op_args=["prepare"])
    stream = PythonOperator(task_id="stream_and_reconcile", python_callable=run, op_args=["stream"])
    publish = PythonOperator(
        task_id="publish_after_quality_gate", python_callable=run, op_args=["publish"]
    )
    prepare >> stream >> publish
if __name__ == "__main__":
    r = dag.test()
    if r.state != "success":
        raise SystemExit("DAG failed: " + str(r.state))
    print("AIRFLOW_DAG_RESULT=success")
