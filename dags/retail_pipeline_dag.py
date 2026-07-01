"""
Daily retail data pipeline DAG.

fetch_products >> generate_orders >> transform >> load_postgres

Each task retries automatically on failure (Airflow handles this - it's
why our load step is idempotent). If a task exhausts its retries, the
on_failure_callback logs a clear alert. Swap send_failure_alert's body
for a Slack/email webhook call to get real notifications.
"""
import logging
import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT_DIR = "/opt/airflow/retail-data-pipeline"
SLACK_WEBHOOK_URL = os.getenv("SLACK_WEBHOOK_URL")

logger = logging.getLogger("retail_pipeline")


def send_failure_alert(context):
    task_id = context["task_instance"].task_id
    dag_id = context["dag"].dag_id
    exec_date = context["ds"]
    message = f"[ALERT] Task '{task_id}' in DAG '{dag_id}' failed for {exec_date}"
    logger.error(message)

    if SLACK_WEBHOOK_URL:
        try:
            requests.post(SLACK_WEBHOOK_URL, json={"text": message}, timeout=5)
        except requests.RequestException as exc:
            logger.error(f"Failed to send Slack alert: {exc}")


default_args = {
    "owner": "pooja",
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "on_failure_callback": send_failure_alert,
}

with DAG(
    dag_id="retail_pipeline",
    description="Daily automated retail ingestion -> transform -> load pipeline",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 6, 1),
    catchup=False,
    tags=["portfolio", "retail", "etl"],
) as dag:

    fetch_products = BashOperator(
        task_id="fetch_products",
        bash_command=f"cd {PROJECT_DIR} && python src/fetch_products.py",
    )

    generate_orders = BashOperator(
        task_id="generate_orders",
        bash_command=f"cd {PROJECT_DIR} && python src/generate_orders.py",
    )

    transform = BashOperator(
        task_id="transform",
        bash_command=f"cd {PROJECT_DIR} && python src/transform.py",
    )

    load_postgres = BashOperator(
        task_id="load_postgres",
        bash_command=f"cd {PROJECT_DIR} && python src/load_postgres.py",
    )

    fetch_products >> generate_orders >> transform >> load_postgres
