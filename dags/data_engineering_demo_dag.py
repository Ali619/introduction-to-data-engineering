from __future__ import annotations

from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="data_engineering_demo_pipeline",
    description="Build a small Data Warehouse from Kafka-loaded raw events.",
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/10 * * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=1)},
    tags=["teaching", "data-engineering", "kafka", "pandas"],
) as dag:
    build_warehouse = BashOperator(
        task_id="build_duckdb_warehouse",
        bash_command="cd /opt/airflow/project && python -m app.warehouse_job",
    )

    pandas_preview = BashOperator(
        task_id="pandas_preview",
        bash_command="cd /opt/airflow/project && python -m app.pandas_analysis",
    )

    build_warehouse >> pandas_preview
