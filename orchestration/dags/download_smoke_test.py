from datetime import UTC, datetime

from airflow.decorators import dag, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook


@dag(start_date=datetime(2026, 12, 1), schedule=None, catchup=False)
def download_smoke_test():
    @task
    def write():
        S3Hook().load_string(
            f"hello {datetime.now(UTC)}",
            key="download/airflow/smoke_test.txt",
            bucket_name="skyview-948218213586-us-east-2-an",
            replace=True,
        )

    write()


download_smoke_test()
