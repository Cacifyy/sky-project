from datetime import datetime

import requests
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import dag, task

OPENNGC_TAG = "v20260501"
OPENNGC_URL = f"https://raw.githubusercontent.com/mattiaverga/OpenNGC/{OPENNGC_TAG}/database_files/NGC.csv"


@dag(start_date=datetime(2026, 12, 1), schedule=None, catchup=False)
def download_openngc():
    @task
    def fetch_and_download(url: str, ts_nodash=None):

        response = requests.get(url, timeout=30)
        response.raise_for_status()

        S3Hook().load_bytes(
            bytes_data=response.content,
            # _nodash is safer for AWS URLs
            key=f"download/static/open_ngc/pulled_at={ts_nodash}/openngc_{OPENNGC_TAG}.csv",
            bucket_name="skyview-948218213586-us-east-2-an",
            replace=True,
        )

    fetch_and_download(url=OPENNGC_URL)


download_openngc()
