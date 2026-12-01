from datetime import datetime, timedelta
import json
import os
import time
import urllib.request
from dotenv import load_dotenv

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

# Project root inside GitHub Codespaces
PROJECT_DIR = "/workspaces/modern-data-platform"
WORKSPACE_PYTHON = "/home/codespace/.python/current/bin/python"

default_args = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
}


def trigger_and_wait_dbt_cloud(**context):
    """Triggers the dbt Cloud deployment job via REST API and polls until completion."""
    load_dotenv(os.path.join(PROJECT_DIR, ".env"), override=True)

    host = os.getenv("DBT_CLOUD_HOST", "https://oo077.us1.dbt.com").rstrip("/")
    account_id = os.getenv("DBT_CLOUD_ACCOUNT_ID")
    job_id = os.getenv("DBT_CLOUD_JOB_ID")
    api_token = os.getenv("DBT_CLOUD_API_TOKEN")

    if not all([account_id, job_id, api_token]):
        raise ValueError("Missing DBT_CLOUD_ACCOUNT_ID, DBT_CLOUD_JOB_ID, or DBT_CLOUD_API_TOKEN in .env")

    headers = {
        "Authorization": f"Token {api_token}",
        "Content-Type": "application/json",
    }

    # 1. Trigger the dbt Cloud job run
    trigger_url = f"{host}/api/v2/accounts/{account_id}/jobs/{job_id}/run/"
    payload = json.dumps({
        "cause": f"Triggered by Apache Airflow DAG run {context['run_id']}"
    }).encode("utf-8")

    req = urllib.request.Request(trigger_url, data=payload, headers=headers, method="POST")
    with urllib.request.urlopen(req) as resp:
        run_data = json.loads(resp.read().decode("utf-8"))["data"]

    run_id = run_data["id"]
    print(f"[dbt Cloud] Triggered Job {job_id} -> Run ID: {run_id}")
    print(f"[dbt Cloud] Monitor URL: {host}/deploy/{account_id}/projects/{run_data.get('project_id')}/runs/{run_id}")

    # 2. Poll dbt Cloud run status until terminal state
    # dbt Cloud status codes: 1=Queued, 2=Starting, 3=Running, 10=Success, 20=Error, 30=Cancelled
    status_url = f"{host}/api/v2/accounts/{account_id}/runs/{run_id}/"
    while True:
        time.sleep(10)
        status_req = urllib.request.Request(status_url, headers=headers, method="GET")
        with urllib.request.urlopen(status_req) as status_resp:
            status_data = json.loads(status_resp.read().decode("utf-8"))["data"]

        status_code = status_data["status"]
        status_human = status_data.get("status_humanized", str(status_code))
        print(f"[dbt Cloud] Run {run_id} status: {status_human} (code={status_code})")

        if status_code == 10:
            print(f"[dbt Cloud] Run {run_id} SUCCEEDED! Star Schema & tests verified.")
            return run_id
        elif status_code in (20, 30):
            raise RuntimeError(f"[dbt Cloud] Run {run_id} FAILED with status: {status_human}")


with DAG(
    dag_id="ecommerce_end_to_end_pipeline",
    description="End-to-end ELT orchestration: Neon + Kafka -> S3 Delta -> BigQuery -> dbt Cloud Star Schema",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["ecommerce", "lakehouse", "bigquery", "dbt"],
) as dag:

    # Task 1: Sync OLTP tables from Neon PostgreSQL -> BigQuery raw_stage
    sync_neon_oltp_to_bq = BashOperator(
        task_id="sync_neon_oltp_to_bq",
        bash_command=f"cd {PROJECT_DIR} && {WORKSPACE_PYTHON} warehouse/neon_to_bigquery_loader.py",
    )

    # Task 2: Ingest Kafka stream -> AWS S3 Bronze JSON & Silver Delta Lake
    ingest_kafka_to_s3_delta = BashOperator(
        task_id="ingest_kafka_to_s3_delta",
        bash_command=f"cd {PROJECT_DIR} && {WORKSPACE_PYTHON} lakehouse/lakehouse_bronze_silver.py",
    )

    # Task 3: Export active Silver Delta snapshot -> S3 export/ & load into BigQuery raw_stage
    stage_silver_s3_to_bq = BashOperator(
        task_id="stage_silver_s3_to_bq",
        bash_command=(
            f"cd {PROJECT_DIR} && "
            f"{WORKSPACE_PYTHON} lakehouse/export_silver_to_staging.py && "
            f"{WORKSPACE_PYTHON} warehouse/s3_to_bigquery_loader.py"
        ),
    )

    # Task 4: Trigger dbt Cloud job to build Gold Star Schema & run all 10 data quality tests
    trigger_dbt_cloud_build = PythonOperator(
        task_id="trigger_dbt_cloud_build",
        python_callable=trigger_and_wait_dbt_cloud,
    )

    # Define execution dependencies:
    # Both OLTP sync and Streaming->Lakehouse->Staging must succeed before dbt builds the Star Schema
    ingest_kafka_to_s3_delta >> stage_silver_s3_to_bq
    [sync_neon_oltp_to_bq, stage_silver_s3_to_bq] >> trigger_dbt_cloud_build
