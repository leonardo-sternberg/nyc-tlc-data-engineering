"""Load one month of High Volume FHV trips end to end:

    resolve_month -> download -> upload_to_gcs -> dbt_build

1. resolve_month: reads the month from the run parameters (year, month).
2. download:      fetches the TLC Parquet file into datasets/ (skipped if it is already there).
3. upload_to_gcs: pipeline.upload_to_gcs, skipped by the script itself when the bucket has the same file.
4. dbt_build:     dbt build --select fct_trips+ (fact table + aggregates + their tests) for that month.

Every step is idempotent: running the same month again replaces it, never duplicates it.
Triggered by hand for now (Trigger -> set year and month).
"""

import os
import urllib.request
from pathlib import Path

import pendulum
from airflow.sdk import Param, dag, get_current_context, task

PROJECT_DIR = Path(os.environ["TLC_PROJECT_DIR"])     # /opt/airflow/project, set in docker-compose.yml
TLC_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data/fhvhv_tripdata_{ym}.parquet"


@dag(
    schedule=None,
    start_date=pendulum.datetime(2026, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,                                  # one month at a time: dbt shares dbt/target/
    params={
        "year": Param(2025, type="integer", minimum=2024, description="Year of the month to load"),
        "month": Param(12, type="integer", minimum=1, maximum=12, description="Month to load (1-12)"),
    },
    tags=["fhvhv", "monthly"],
)
def fhvhv_monthly_load():

    @task
    def resolve_month() -> dict:
        """Turn the run parameters into the forms the next tasks need."""
        params = get_current_context()["params"]
        year, month = params["year"], params["month"]
        return {"year": year, "month": month, "ym": f"{year}-{month:02d}"}   # ym: "2025-12"

    @task
    def download(m: dict) -> str:
        """Download the month's file from the TLC site, unless it is already in datasets/."""
        target = PROJECT_DIR / "datasets" / f"fhvhv_tripdata_{m['ym']}.parquet"
        if target.exists():
            print(f"Already downloaded: {target} ({target.stat().st_size / 1e6:,.0f} MB), skipping")
            return str(target)

        url = TLC_URL.format(ym=m["ym"])
        partial = target.with_suffix(".parquet.part")   # write to a temp name, rename at the end:
        print(f"Downloading {url}")                     # a failed download never leaves a broken .parquet
        urllib.request.urlretrieve(url, partial)
        partial.rename(target)
        print(f"Saved {target} ({target.stat().st_size / 1e6:,.0f} MB)")
        return str(target)

    @task.bash(cwd=str(PROJECT_DIR))
    def upload_to_gcs(m: dict, downloaded: str) -> str:
        """Same command as on Windows, with the venv's Python. `downloaded` only orders the tasks."""
        return f'"$TLC_PYTHON" -m pipeline.upload_to_gcs fhvhv --months {m["ym"]}'

    @task.bash(cwd=str(PROJECT_DIR / "dbt"))
    def dbt_build(m: dict) -> str:
        """Fact table, both aggregates and their tests for one month (~5-6 GB billed)."""
        return f'"$TLC_DBT" build --select fct_trips+ --vars "{{year: {m["year"]}, month: {m["month"]}}}"'

    month = resolve_month()
    uploaded = upload_to_gcs(month, download(month))
    uploaded >> dbt_build(month)                        # >> sets order when no value is passed


fhvhv_monthly_load()
