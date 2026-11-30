import os
import psycopg2
import pandas as pd
from datetime import datetime, timezone
from google.cloud import bigquery
from google.oauth2 import service_account
from dotenv import load_dotenv

load_dotenv()

# 1. Connect to Neon PostgreSQL
pg_conn = psycopg2.connect(
    host=os.getenv("NEON_HOST"),
    port=os.getenv("NEON_PORT", 5432),
    dbname=os.getenv("NEON_DATABASE"),
    user=os.getenv("NEON_USER"),
    password=os.getenv("NEON_PASSWORD"),
    sslmode=os.getenv("NEON_SSLMODE", "require")
)

# 2. Connect to Google BigQuery
creds = service_account.Credentials.from_service_account_file(
    os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "config/gcp_key.json")
)
bq_client = bigquery.Client(credentials=creds, project=creds.project_id)
dataset_id = os.getenv("BQ_RAW_DATASET", "raw_stage")

tables = ["categories", "customers", "products", "orders", "order_items"]
load_timestamp = datetime.now(timezone.utc)

print("Starting Neon PostgreSQL -> BigQuery raw_stage sync...")
for tbl in tables:
    df = pd.read_sql(f"SELECT * FROM {tbl};", pg_conn)
    # Convert UUIDs/Decimals to standard BigQuery-friendly types
    for col in df.columns:
        if df[col].dtype == "object":
            df[col] = df[col].astype(str)
    df["_loaded_at"] = load_timestamp

    target_table = f"{creds.project_id}.{dataset_id}.raw_{tbl}"
    job_config = bigquery.LoadJobConfig(write_disposition="WRITE_TRUNCATE")
    job = bq_client.load_table_from_dataframe(df, target_table, job_config=job_config)
    job.result()
    print(f"  [OK] Loaded {len(df):4d} rows into {target_table}")

pg_conn.close()
print("All OLTP tables successfully staged in BigQuery!")