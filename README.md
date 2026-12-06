# NYC Taxi & Limousine data engineering study

A learning project built on the public [NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).

## Goal

Go through a full data engineering path with a dataset that does not fit in memory:

1. Local exploration with pandas: memory usage, data quality EDA
2. Data larger than RAM: pandas vs Polars vs DuckDB
3. Ingestion into Google Cloud Storage and BigQuery external tables
4. dbt staging models with tests
5. Kimball star schema (facts and dimensions)
6. Dashboards
7. Orchestration with Airflow

**Status:** steps 1 to 7 done (v0.7.0). See [CHANGELOG.md](CHANGELOG.md).

## Notebooks

| Notebook | What it does |
|---|---|
| `01_memory_analysis.ipynb` | Memory usage of FHVHV in pandas and dtype optimization |
| `02_eda_quality.ipynb` | Data quality checks and proposed dbt rules |
| `02b_eda_auto.ipynb` | Automatic EDA reports with Sweetviz (saved to `reports/`) |
| `03_benchmark.ipynb` | pandas vs Polars vs DuckDB on all 24 FHVHV months (483M rows): time, peak memory, threads |
| `04_bigquery.ipynb` | BigQuery external table over GCS: schema drift, what drives cost, bytes-billed cap, same query as DuckDB (bills ~34 GB per run) |

The benchmark query itself is in `benchmarks/fhvhv_aggregate.py`, run once per engine in a separate process.

## Data

Not versioned (about 12 GB). Download into a `datasets/` folder:

- Trip records (Parquet, monthly), 2024 and 2025: `yellow`, `green`, `fhv`, `fhvhv`
  `https://d37ci6vzurychx.cloudfront.net/trip-data/<type>_tripdata_<YYYY-MM>.parquet`
- Taxi Zone Lookup: `taxi_zone_lookup.csv`, from the same TLC page

## Setup

```bash
python -m venv .venv
.venv\Scripts\activate        # Windows
pip install -r requirements.txt
nbstripout --install --attributes .gitattributes
```

Run the notebooks with the `.venv` kernel.

## Google Cloud setup

Values (project, region, bucket, datasets) live in `config.toml`. Code authenticates as a service account
through **impersonation**, so no key file is ever downloaded:

1. Install the Google Cloud CLI and run `gcloud init`
2. Enable the APIs: `storage`, `bigquery`, `iam`, `iamcredentials`
3. Create the service account `tlc-pipeline` with `roles/storage.objectAdmin`, `roles/bigquery.dataEditor` and `roles/bigquery.jobUser`
4. Give your user `roles/iam.serviceAccountTokenCreator` on that service account
5. Create local credentials that impersonate it:
   ```bash
   gcloud auth application-default login --impersonate-service-account tlc-pipeline@<project>.iam.gserviceaccount.com
   ```
6. Check the connection: `python -m pipeline.check_gcp`
7. After uploading, create the BigQuery external table: `python -m pipeline.create_raw_tables fhvhv`

## Upload to GCS

```bash
python -m pipeline.upload_to_gcs fhvhv --months 2025-01 --dry-run   # preview
python -m pipeline.upload_to_gcs fhvhv                              # every month found locally
```

Files land in hive-partitioned paths (`fhvhv/year=2025/month=01/...`). The script is idempotent:
files whose CRC32C checksum already matches the bucket are skipped.

## dbt

The dbt project lives in `dbt/` and connects to BigQuery with the same impersonated credentials
(`method: oauth` in `dbt/profiles.yml`, so no key file). Run every command from the `dbt/` folder:

```bash
cd dbt
dbt debug                                    # check the connection
dbt seed                                     # load seeds/taxi_zone_lookup.csv into staging.taxi_zone_lookup
dbt build --exclude fct_trips+               # staging view + dimensions, with their tests
dbt build --select fct_trips+ --vars "{year: 2024, month: 1}"  # load one month: fact + aggregates
dbt test --select "test_name:accepted_range" # run only the range tests
dbt docs generate --vars "{year: 2024, month: 1}"   # documentation site and catalog
dbt docs serve                               # open it at http://localhost:8080 (lineage graph)
```

`fct_trips` and the aggregates built from it need `--vars` (see [Star schema](#star-schema)), so a plain
`dbt run`, `dbt build` or `dbt docs generate` stops with "Required var 'year' not found": exclude them
(`--exclude fct_trips+`, the `+` adds everything downstream) or pass a month. `dbt docs generate` only
compiles the models with that month, it loads nothing.

| Layer | Dataset | Contents |
|---|---|---|
| raw | `raw` | `fhvhv_trips`: external table over the Parquet files in GCS (source) |
| staging | `staging` | `stg_fhvhv_trips` view: renamed columns, `company` from the license number, Y/N flags as booleans, `cbd_congestion_fee` = 0 before 2025. No rows removed. `taxi_zone_lookup` seed |
| marts | `marts` | Star schema: `fct_trips`, `dim_zone`, `dim_date`, `dim_company` (tables), and the dashboard aggregates `agg_trips_daily`, `agg_trips_hourly` |
| test failures | `dbt_test__audit` | Failing rows of the range tests (`fare_out_of_range`, `driver_pay_out_of_range`), replaced on every run |

Datasets use the `+schema` name exactly as written (`marts`, not dbt's default `staging_marts`), thanks to
`dbt/macros/generate_schema_name.sql`.

**Tests and cost.** A test is a query that returns the rows breaking a rule. On the external table each
test reads its column across all 24 months, so `dbt test` bills about 20 GB of the free tier. Partition
columns (`partition_year`, `partition_month`) come from the folder names and cost nothing to read.
`accepted_range` is a custom generic test in `dbt/tests/generic/`. Negative fares and driver pay (a few
thousand rows per month) are reported as warnings; the fact table keeps them, flagged.

## Star schema

Kimball design for the High Volume FHV trips, in the `marts` dataset:

```
                 dim_date
                    │ pickup_date
dim_zone ──── fct_trips ──── dim_company
   (pickup and dropoff zone)   (license_number)
```

| Table | Grain | Rows | Built from |
|---|---|---|---|
| `fct_trips` | one trip | ~20M per month | `stg_fhvhv_trips`, one month per run |
| `dim_zone` | one TLC zone | 265 | `taxi_zone_lookup` seed. Used twice by the fact (role-playing) |
| `dim_date` | one day | 731 (2024-2025) | generated in SQL |
| `dim_company` | one HVFHS license | 4 | written in SQL (Juno, Uber, Via, Lyft) |

The fact holds only keys, timestamps, measures (miles, duration, fare, fees, tips, driver pay) and flags.
Descriptive attributes live in the dimensions. Negative fares (likely refunds or adjustments) are kept and
flagged with `is_negative_fare`.

**Loading `fct_trips`.** It is an incremental model partitioned by `pickup_date` (one partition per day)
and clustered by `license_number` and `pickup_location_id`. Each run loads one month:

```bash
dbt build --select fct_trips --vars "{year: 2024, month: 3}"
```

- The month filter on `partition_year` / `partition_month` always applies, so BigQuery opens only that
  month's file: **~2.9 GB billed per month**.
- `insert_overwrite` replaces that month's days, so re-running a month does not duplicate rows.
- `copy_partitions` moves the new days in with free copy jobs instead of a `MERGE` (which doubled the cost).
- With `--vars`, the 8 tests (`not_null`, `relationships` to each dimension) only check that month:
  ~0.3 GB per test no matter how many months are loaded.
- **Do not use `--full-refresh`** unless the columns change: it rebuilds the table with only the month
  passed in `--vars`, so every month must be loaded again afterwards.

All 24 months are loaded: 483,060,132 trips. Rows per month cost nothing to check, from partition
metadata:

```sql
select substr(partition_id, 1, 6) as year_month, sum(total_rows) as trips
from `nyc-tlc-de-4821.marts.INFORMATION_SCHEMA.PARTITIONS`
where table_name = 'fct_trips'
group by 1 order by 1
```

| Months loaded | Storage | Monthly storage cost |
|---|---|---|
| 2 | ~5.9 GB | free (10 GiB free tier) |
| 24 (current) | ~72 GB (67.5 GiB) | ~US$1.10, ~US$0.55 after 90 days unchanged (long-term) |

## Dashboard aggregates

Dashboards never read `fct_trips`: every chart would scan GBs. They read two small aggregate tables, built
from the fact one month per run, like it (`dbt build --select fct_trips+ --vars ...` loads all three).

| Table | Grain | Rows (24 months) | Size | Billed per month loaded |
|---|---|---|---|---|
| `agg_trips_daily` | pickup day x company x pickup zone | 377,187 | ~48 MiB | ~1.4 GB |
| `agg_trips_hourly` | pickup month x day of week x hour x company | 8,064 | <1 MiB | ~0.8 GB |

- Both store **sums and counts, never averages**. The dashboard divides (`SUM(total_fare) / SUM(trips)`),
  so averages stay correct for any filter. An average of averages would weight a day with 10 trips the same
  as a day with 1,000.
- Dimension names (borough, zone, company, day name) are copied in, so the dashboard needs no joins.
- `agg_trips_hourly.days` counts the calendar days in each row (4 or 5 Mondays in a month), so trips per
  day is `trips / days`. It also absorbs the missing 2 a.m. hour on daylight saving Sundays (March), when
  Lyft records no trips but Uber does.
- `days` is **semi-additive**: it adds up over months but not over companies (each company row repeats the
  same days). Trips per day across companies is `SUM(trips) / (SUM(days) / COUNT_DISTINCT(company))`.
- Both sums match the fact table: 483,060,132 trips.

## Dashboard

A Looker Studio report over the two aggregates, with report-level filters for date range and company:

| Page | Source | Charts |
|---|---|---|
| Overview | `agg_trips_daily` | Scorecards (trips, avg fare, avg tip, avg duration), trips per month by company |
| Where | `agg_trips_daily` | Trips and avg fare by pickup borough, top pickup zones (trips, avg fare, avg miles) |
| When | `agg_trips_hourly` | Heatmap of trips per day by hour and day of week |

Calculated fields in Looker Studio (data source, **Add a field**):

| Field | Formula |
|---|---|
| Avg fare | `SUM(total_fare) / SUM(trips)` |
| Avg tip | `SUM(total_tips) / SUM(trips)` |
| Avg distance (miles) | `SUM(total_miles) / SUM(trips)` |
| Avg duration (min) | `SUM(total_duration_seconds) / SUM(trips) / 60` |
| Trips per day (hourly source) | `SUM(trips) / (SUM(days) / COUNT_DISTINCT(company))` |

Notes from building it:
- Set numeric ids (`pickup_location_id`, `day_of_week`, `pickup_hour`) to aggregation **None**, and
  `pickup_hour` to type **Number**: Looker Studio guesses sum and a time-of-day type.
- The Where page filters out the `EWR`, `N/A` and `Unknown` boroughs (about 20k trips): sorted by average
  fare, Newark (31 trips) came first. Averages over tiny volumes are noise.
- Clicking a chart point cross-filters the other charts on the page (turn it off in **Chart interactions**).
- Each chart is one BigQuery query on the aggregates (10 MB minimum billed), and results are cached for
  about 12 hours. If the report is shared with the owner's credentials, viewers' queries are billed to
  this project.

## Airflow

A local Airflow (in Docker) runs the monthly load as one DAG, `fhvhv_monthly_load`:

```
resolve_month -> download -> upload_to_gcs -> dbt_build
```

| Task | What it does | When it skips |
|---|---|---|
| `resolve_month` | Reads `year` and `month` from the run parameters | never |
| `download` | Fetches `fhvhv_tripdata_YYYY-MM.parquet` from the TLC site into `datasets/` (to a `.part` file, renamed at the end) | the file is already in `datasets/` |
| `upload_to_gcs` | `python -m pipeline.upload_to_gcs fhvhv --months YYYY-MM` | the bucket has the same file (CRC32C) |
| `dbt_build` | `dbt build --select fct_trips+ --vars ...`: fact, both aggregates, 21 tests | never (it replaces the month) |

Every task is idempotent, so a month can be run again safely: re-running 2025-12 kept exactly the same row
counts. A run for a month already downloaded and uploaded takes about 2 minutes and bills ~5-6 GB.

**Requirements:** WSL 2 and Docker Desktop (Windows), with the Google ADC file from
[Google Cloud setup](#google-cloud-setup) in `%APPDATA%\gcloud\`.

**Start it** (from `airflow/`):

```powershell
Copy-Item .env.example .env    # then fill in the two secrets, see the comments in the file
docker compose build           # first time only: official image + dbt venv (a few minutes)
docker compose up -d           # Postgres + Airflow in the background
```

Open http://localhost:8080 (no login, bound to localhost only), open `fhvhv_monthly_load`, click
**Trigger** and choose `year` and `month`.

**How it is set up** (`airflow/`):

| File | Contents |
|---|---|
| `docker-compose.yml` | Postgres 17 (metadata database) and Airflow 3.3.2 with `LocalExecutor`: `airflow-init` (creates the tables, then exits), `api-server` (UI), `scheduler`, `dag-processor` |
| `Dockerfile` | Official Airflow image plus a separate venv with dbt and the Google libraries, at the versions in `requirements.txt`. Airflow pins hundreds of packages, so dbt gets its own environment |
| `.env.example` | Names of the two secrets (JWT secret, Fernet key). The real `.env` is ignored by git |
| `dags/hello.py` | First DAG to learn the UI: a Python task passing a value (XCom) to a Bash task |
| `dags/fhvhv_monthly_load.py` | The monthly load |

The containers see the project through bind mounts (nothing is copied): `pipeline/`, `config.toml` (read
only), `dbt/` and `datasets/` under `/opt/airflow/project`, and only the ADC file from `%APPDATA%\gcloud`
(read only, through `GOOGLE_APPLICATION_CREDENTIALS`). The code runs unchanged, with the same
impersonated service account as on Windows. Check the connection from inside a container:

```powershell
docker compose exec -w /opt/airflow/project airflow-scheduler bash -c '$TLC_PYTHON -m pipeline.check_gcp'
docker compose exec -w /opt/airflow/project/dbt airflow-scheduler bash -c '$TLC_DBT debug'
```

**No schedule, on purpose.** The DAG only runs when triggered. Scheduled, it would load months after
2025, which the project does not model (`dim_date` stops at 2025-12-31, so the `relationships` tests would
fail). A schedule would look like this:

- `schedule="0 6 15 * *"` (cron: 06:00 UTC on the 15th of every month)
- target month = run date minus 2 months (the TLC publishes about two months late)
- `retries` on `download`, one day apart, to wait for a file not published yet
- `catchup=False`, so turning it on does not replay every month since `start_date`
- `dim_date` extended to the new years first

**Stop and remove:**

```powershell
docker compose down        # stop and remove the containers (run history kept in the Postgres volume)
docker compose down -v     # also delete the Postgres volume (run history)
docker image rm nyc-tlc-airflow:3.3.2 postgres:17   # free the disk
docker builder prune       # the official Airflow base image lives in the build cache, not as a tagged image
```

## Delete and rebuild

Processing fits the free tier (1 TiB of queries per month), storage does not: the GCS files (~11 GB, 5 GB
free) and a full `fct_trips` (~71 GB, 10 GiB free) cost a little every day. Everything can be rebuilt from
the public TLC files and this repository, so delete what costs when the project is paused.

The commands below use your own `gcloud` account. `bq rm` asks for confirmation before deleting.

**Pause (delete what costs, keep everything else):**

```bash
bq rm -t nyc-tlc-de-4821:marts.fct_trips                  # the fact table
gcloud storage rm --recursive gs://nyc-tlc-de-4821-raw/fhvhv  # the Parquet files (the empty bucket is free)
```

The dimensions, views and external table stay (they cost nothing). Queries on `raw` and `staging` fail
until the files are uploaded again.

**Full teardown (end of the project):**

```bash
bq rm -r -d nyc-tlc-de-4821:marts
bq rm -r -d nyc-tlc-de-4821:dbt_test__audit
bq rm -r -d nyc-tlc-de-4821:staging_dbt_test__audit       # old name of the test failures dataset
bq rm -r -d nyc-tlc-de-4821:staging
bq rm -r -d nyc-tlc-de-4821:raw
gcloud storage rm --recursive gs://nyc-tlc-de-4821-raw     # files and bucket
```

**Rebuild** (in this order, from the project root; the files must be in `datasets/`, see [Data](#data)):

| Step | Command | Needed after | Billed |
|---|---|---|---|
| 1. Recreate the bucket | `gcloud storage buckets create gs://nyc-tlc-de-4821-raw --location=us-central1` | teardown | free |
| 2. Upload the files | `python -m pipeline.upload_to_gcs fhvhv` | pause, teardown | free (upload) |
| 3. External table | `python -m pipeline.create_raw_tables fhvhv` | teardown | free |
| 4. Seed, views and dimensions | `cd dbt` then `dbt seed` and `dbt run --exclude fct_trips+` | teardown | a few MB |
| 5. Fact and aggregates, one month per run | `dbt build --select fct_trips+ --vars "{year: 2024, month: 1}"` | pause, teardown | ~2.9 GB + ~1 GB of tests + ~2.2 GB of aggregates per month |

To load all 24 months, loop in PowerShell:

```powershell
foreach ($y in 2024, 2025) { foreach ($m in 1..12) { dbt build --select fct_trips+ --vars "{year: $y, month: $m}" } }
```

A full rebuild of 24 months bills about 150 GB of queries, inside the free tier. The Looker Studio report
keeps working after a rebuild: it points to the table names, not to the data.

Steps 2 and 5 can also run month by month from Airflow: trigger `fhvhv_monthly_load` once per month (it
downloads the file too, so `datasets/` can start empty). The DAG runs one month at a time
(`max_active_runs=1`), because dbt runs share `dbt/target/`.
