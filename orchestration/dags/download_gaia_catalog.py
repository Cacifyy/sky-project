from datetime import datetime, timedelta
from os import getenv

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.sdk import dag, task

# split magnitudes into tuples to keep jobs short and retryable
BANDS = [
    (0, 6),
    (6, 10.5),
    (10.5, 11),
    (11, 11.5),
    (11.5, 11.75),
    (11.75, 12),
    (12, 12.25),
    (12.25, 12.5),
    (12.5, 12.75),
    (12.75, 13),
]


@dag(start_date=datetime(2026, 12, 1), schedule=None, catchup=False)
def download_gaia_catalog():

    @task(
        # Limit to one job at a time due to sign in/out session issues brought by parallel downloads.
        max_active_tis_per_dagrun=1,
        retries=3,
        retry_delay=timedelta(minutes=2),
    )  # Safely stays under 5 job limit
    def download_band(
        band,
        ts_nodash=None,  # ts_nodash asks airflow to pass on a runtime timestamp
    ):
        lo, hi = band
        # Query is in ADQL (Astronomical Data Query Language)
        query = f"""
                SELECT source_id, ra, dec, phot_g_mean_mag, bp_rp, parallax, pmra, pmdec, ref_epoch
                FROM gaiadr3.gaia_source
                WHERE phot_g_mean_mag <= {hi}
                AND phot_g_mean_mag > {lo}
                """
        print(query)

        gaia_user = getenv("GAIA_USER")
        gaia_password = getenv("GAIA_PASSWORD")

        from astroquery.gaia import Gaia

        Gaia.ROW_LIMIT = -1  # By default, Gaia limits to 50,000 rows
        # Try and Finally to prevent dag failure on Gaia logout
        try:
            Gaia.login(
                user=gaia_user, password=gaia_password
            )  # Signing in allows for unlimited download size
            if not Gaia._TapPlus__isLoggedIn:
                raise RuntimeError("Gaia login failed")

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
        finally:
            try:
                Gaia.logout()
            except Exception as e:  # noqa: BLE001
                print(f"logout failed, ignoring: {e}")

    download_band.expand(band=BANDS)


download_gaia_catalog()
