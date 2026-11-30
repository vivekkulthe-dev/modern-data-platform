import io
import os
from datetime import datetime, timezone
import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv
from google.cloud import bigquery
from google.oauth2 import service_account

load_dotenv()

# --- AWS Configuration ---
AWS_ACCESS_KEY = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
AWS_REGION = os.getenv("AWS_REGION", "eu-north-1")
S3_BUCKET = os.getenv("AWS_S3_BUCKET")
S3_KEY = "export/orders_events/staged_events.parquet"

# --- GCP BigQuery Configuration ---
GCP_KEY_PATH = os.getenv("GOOGLE_APPLICATION_CREDENTIALS", "config/gcp_key.json")
BQ_DATASET = os.getenv("BQ_RAW_DATASET", "raw_stage")
BQ_TABLE_NAME = "staging_orders_events"


def get_s3_file_stream(bucket: str, key: str) -> io.BytesIO:
    """Streams Parquet file directly from AWS S3 into an in-memory buffer."""
    print(f"1. Downloading staging file from s3://{bucket}/{key} into memory...")
    s3 = boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
        region_name=AWS_REGION
    )
    buffer = io.BytesIO()
    s3.download_fileobj(bucket, key, buffer)
    buffer.seek(0)
    return buffer


def augment_with_audit_metadata(parquet_buffer: io.BytesIO, source_uri: str) -> pa.Table:
    """Reads Parquet buffer and appends enterprise audit and lineage tracking columns."""
    print("2. Parsing Parquet schema and appending audit columns (_loaded_at, _source_file_uri)...")
    table = pq.read_table(parquet_buffer)
    
    row_count = table.num_rows
    now_utc = datetime.now(timezone.utc)
    
    # Construct metadata columns matching total rows
    loaded_at_array = pa.array([now_utc] * row_count, type=pa.timestamp("us", tz="UTC"))
    source_uri_array = pa.array([source_uri] * row_count, type=pa.string())
    
    # Append columns
    table = table.append_column("_loaded_at", loaded_at_array)
    table = table.append_column("_source_file_uri", source_uri_array)
    
    return table


def load_table_to_bigquery(arrow_table: pa.Table, dataset_id: str, table_id: str):
    """Executes an atomic BigQuery LoadJob using Google Cloud credentials."""
    print(f"3. Authenticating with BigQuery using credentials: {GCP_KEY_PATH}...")
    credentials = service_account.Credentials.from_service_account_file(GCP_KEY_PATH)
    client = bigquery.Client(credentials=credentials, project=credentials.project_id)
    
    full_table_id = f"{credentials.project_id}.{dataset_id}.{table_id}"
    print(f"Target BigQuery Table: {full_table_id}")
    
    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        source_format=bigquery.SourceFormat.PARQUET,
        autodetect=True
    )
    
    # Write augmented Arrow table into in-memory buffer for upload
    upload_buffer = io.BytesIO()
    pq.write_table(arrow_table, upload_buffer)
    upload_buffer.seek(0)
    
    print(f"4. Submitting BigQuery Load Job for {arrow_table.num_rows} records...")
    load_job = client.load_table_from_file(
        upload_buffer,
        full_table_id,
        job_config=job_config
    )
    
    load_job.result()  # Wait for job to finish
    
    destination_table = client.get_table(full_table_id)
    print("\n" + "=" * 60)
    print("BIGQUERY STAGING LOAD REPORT")
    print("=" * 60)
    print(f"Table Name        : {destination_table.table_id}")
    print(f"Total Rows Loaded : {destination_table.num_rows}")
    print(f"Total Bytes       : {destination_table.num_bytes} bytes")
    print(f"Schema Fields     : {len(destination_table.schema)}")
    print(f"Audit Status      : '_loaded_at' and '_source_file_uri' populated.")
    print("=" * 60)


def main():
    source_uri = f"s3://{S3_BUCKET}/{S3_KEY}"
    parquet_buffer = get_s3_file_stream(S3_BUCKET, S3_KEY)
    augmented_table = augment_with_audit_metadata(parquet_buffer, source_uri)
    load_table_to_bigquery(augmented_table, BQ_DATASET, BQ_TABLE_NAME)


if __name__ == "__main__":
    main()