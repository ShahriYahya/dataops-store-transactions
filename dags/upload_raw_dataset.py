"""Upload dirty_store_transactions.csv to s3://dataops-bronze/raw/ in RustFS.

This DAG plays the role of the data generator. It has no schedule: trigger it once from the
UI (or upload the file by hand in the RustFS console, http://localhost:9001).
"""

from __future__ import annotations

from datetime import datetime, timedelta

from airflow.sdk import DAG, task

S3_CONN_ID = "rustfs_conn"
BUCKET = "dataops-bronze"
KEY = "raw/dirty_store_transactions.csv"
SOURCE_URL = (
    "https://raw.githubusercontent.com/erkansirin78/datasets/refs/heads/master/"
    "dirty_store_transactions.csv"
)

with DAG(
    dag_id="upload_raw_dataset",
    description="Download the dirty dataset and upload it to the RustFS bronze bucket",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    default_args={"owner": "dataops", "retries": 2, "retry_delay": timedelta(seconds=30)},
    tags=["dataops", "rustfs"],
) as dag:

    @task
    def download_and_upload() -> str:
        import requests

        from airflow.providers.amazon.aws.hooks.s3 import S3Hook

        response = requests.get(SOURCE_URL, timeout=60)
        response.raise_for_status()

        hook = S3Hook(aws_conn_id=S3_CONN_ID)
        if not hook.check_for_bucket(BUCKET):
            hook.create_bucket(bucket_name=BUCKET)
        hook.load_bytes(response.content, key=KEY, bucket_name=BUCKET, replace=True)

        print(f"Uploaded {len(response.content)} bytes to s3://{BUCKET}/{KEY}")
        return f"s3://{BUCKET}/{KEY}"

    download_and_upload()
