# Airflow-style DAG example. Optional integration code; the local orchestrator
# in src/orchestrator.py runs without Airflow installed.
# Portfolio note: example pattern only, not a claim of production operation.

from datetime import datetime

try:
    from airflow import DAG
    from airflow.operators.python import PythonOperator
except ImportError:  # Allows documentation readers without Airflow to import safely.
    DAG = None
    PythonOperator = None


def extract() -> None:
    print("Extract open-data snapshot")


def apply_cdc() -> None:
    print("Apply incremental CDC changes idempotently")


def publish_mart() -> None:
    print("Publish freshness and access mart")


if DAG is not None:
    with DAG(
        dag_id="open_data_incremental_elt_example",
        start_date=datetime(2026, 1, 1),
        schedule="@daily",
        catchup=False,
        tags=["open-data", "elt", "portfolio-example"],
    ) as dag:
        extract_task = PythonOperator(task_id="extract", python_callable=extract)
        cdc_task = PythonOperator(task_id="apply_cdc", python_callable=apply_cdc)
        mart_task = PythonOperator(task_id="publish_mart", python_callable=publish_mart)
        extract_task >> cdc_task >> mart_task
