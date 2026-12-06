from datetime import datetime

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import dag, task

# Download is capped per job so we retrieve stars within a magnitude range using tuples.
BANDS = [(0, 6)]


@dag(start_date=datetime(2026, 12, 1), schedule=None, catchup=False)
def download_gaia_catalog():

    @task
    def download_band(
        band, ts_nodash=None
    ):  # ts_nodash asks airflow to pass on a runtime timestamp
        lo, hi = band
        query = f"""
                SELECT source_id, ra, dec, phot_g_mean_mag, bp_rp, parallax, pmra, pmdec, ref_epoch
                FROM gaiadr3.gaia_source
                WHERE phot_g_mean_mag <= {hi}
                AND phot_g_mean_mag > {lo}
                """
        print(query)

        from astroquery.gaia import Gaia

        # _async for larger jobs (anything over 2000 rows)
        job = Gaia.launch_job_async(query)
        results = job.get_results()
        print(f"g {lo}-{hi}: {len(results)} rows")

        # Use BytesIO to avoid touching disk with temporary files. Temp files become necessary at ~1GB.
        from io import BytesIO

        buf = BytesIO()
        results.to_pandas().to_parquet(buf, index=False)
        S3Hook().load_bytes(
            buf.getvalue(),
            # _nodash is safer for AWS URLs
            key=f"download/static/gaia_dr3/pulled_at={ts_nodash}/g_{lo}_{hi}.parquet",
            bucket_name="skyview-948218213586-us-east-2-an",
            replace=True,
        )

    download_band.expand(band=BANDS)


download_gaia_catalog()
