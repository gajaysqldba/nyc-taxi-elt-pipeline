# NYC Taxi ELT Pipeline (GCP, Airflow, dbt, GitHub Actions)

An end-to-end, production-style batch ELT pipeline built on Google Cloud Platform (Always Free Tier) that ingests monthly NYC TLC Yellow Taxi trip records (Parquet) and Taxi Zone lookup data (CSV), orchestrates ingestion and transformation via Apache Airflow + Cosmos, models a partitioned/clustered star schema in BigQuery with dbt Core, and validates every Pull Request with GitHub Actions CI.

---

## Architecture

```mermaid
flowchart LR
    A["NYC TLC CloudFront\nParquet + Zone CSV"] -->|Airflow PythonOperator\nHTTP retries & backoff| B[("GCS Bronze\ngs://gajay-airflow-staging-2026")]
    B -->|GCSToBigQueryOperator\nWRITE_TRUNCATE + partition| C[("BigQuery Raw\nraw_dev")]
    C -->|dbt Core + Cosmos\nstaging_dev| D["Silver Layer\nstg_yellow_taxi\nstg_taxi_zones"]
    D -->|dbt Core\nmarts_dev| E["Gold Star Schema\nfct_trips + dims\nmart_daily_borough_revenue"]
    F["GitHub Actions CI\nRuff + dbt parse"] -.->|Validates PRs to develop| D
```


### Tech Stack
* **Orchestration:** Apache Airflow (GitHub Codespaces) + Astronomer Cosmos (`InvocationMode.SUBPROCESS`)
* **Data Lake (Bronze):** Google Cloud Storage (`us-central1`, Uniform Bucket-Level Access, 7-day lifecycle deletion rule)
* **Data Warehouse (Silver & Gold):** Google BigQuery (`raw_dev`, `staging_dev`, `marts_dev` in `us-central1`)
* **Transformation & Testing:** dbt Core (`dbt-bigquery`) with seeds, incremental models, schema tests, and custom singular tests
* **CI/CD & Code Quality:** GitHub Actions (`.github/workflows/ci.yml`), Ruff (Python linting), and `dbt parse` validation
* **Security:** Least-privilege GCP Service Account (`sa-data-pipeline-dev`), strict `.gitignore`, and encrypted GitHub Actions / Codespaces secrets (`GCP_SA_KEY_JSON`)

---

## Data Lineage

![dbt Lineage Graph](docs/images/dbt-lineage-graph.png)

* **Sources (`raw_dev`):** `yellow_taxi_raw`, `taxi_zones_raw`
* **Seeds:** `payment_types`, `vendors`
* **Staging (`staging_dev`):** `stg_yellow_taxi`, `stg_taxi_zones`
* **Dimensions (`marts_dev`):** `dim_zones`, `dim_payment_types`, `dim_vendors`
* **Fact & Aggregate Mart (`marts_dev`):** `fct_trips`, `mart_daily_borough_revenue`
* **Data Quality Tests:** `assert_reasonable_fare_totals`, `assert_valid_trips_have_positive_metrics`, plus `unique`, `not_null`, `relationships`, and `accepted_values` assertions

---

## Data Contract Summary

| Attribute | Specification |
| :--- | :--- |
| **Grain (`fct_trips`)** | One row per unique Yellow Taxi trip |
| **Surrogate Key** | Deterministic `trip_sk` via `dbt_utils.generate_surrogate_key` + deduplication with `QUALIFY ROW_NUMBER() OVER (...) = 1` |
| **Idempotency** | Monthly ingestion-time partitioned `WRITE_TRUNCATE` in BigQuery raw loads; incremental strategy on `fct_trips` |
| **Schema-Drift Handling** | `ALLOW_FIELD_ADDITION` on BigQuery loads + column standardization in `stg_yellow_taxi` (handles drift such as `airport_fee` vs. `Airport_fee` and new congestion fees) |
| **Physical Optimization** | Partitioned by `DATE(pickup_datetime)` and clustered by `pickup_location_id, payment_type` |
| **Audit Metadata** | `_ingested_at` timestamp and `_source_file` GCS URI tracked per raw load |

---

## Repository Structure

```text
nyc-taxi-elt-pipeline/
├── .devcontainer/                 # GitHub Codespaces Airflow setup
├── .github/workflows/ci.yml       # PR CI: Ruff lint + dbt parse
├── airflow/dags/
│   ├── common/callbacks.py        # Failure notification callbacks
│   ├── smoke_test_gcs.py          # GCS connectivity smoke test
│   └── yellow_taxi_ingest_gcs.py  # Main ELT + Cosmos dbt DAG
├── dbt/analytics_project/
│   ├── models/
│   │   ├── staging/               # stg_yellow_taxi, stg_taxi_zones, sources.yml
│   │   └── marts/                 # fct_trips, dims, mart_daily_borough_revenue
│   ├── seeds/                     # payment_types.csv, vendors.csv
│   ├── tests/                     # Custom singular business-rule tests
│   └── dbt_project.yml
├── docs/
│   ├── images/dbt-lineage-graph.png
│   ├── audit-report.md
│   ├── data-dictionary.md
│   └── rfc-architecture.md
└── infra/
```

## Cost-Optimization Benchmarks

BigQuery dry-run benchmarks comparing query bytes scanned on `fct_trips` before vs. after partitioning (`DATE(pickup_datetime)`) and clustering (`pickup_location_id, payment_type`) across a 3-month backfill *(estimated)*[cite: 3]:

| Query Pattern | Before Optimization | After Optimization | Reduction |
| :--- | :--- | :--- | :--- |
| Monthly borough revenue filter (1-month slice across 3 months loaded) | ~580 MB | ~195 MB | ~66.4% |
| Single pickup location + payment type (1-month + cluster filter) | ~580 MB | ~19 MB | ~96.7% |

*Note: Estimates are based on ~2.9–3.4M Yellow Taxi rows/month

---

## Known Edge Cases & Trade-offs

* **No native `trip_id`:** Upstream TLC data has no primary key. We generate a deterministic surrogate key (`trip_sk`) from composite trip attributes and deduplicate via `QUALIFY ROW_NUMBER()`.
* **Dirty upstream metrics:** Raw Parquet files contain negative fares/amounts, zero-distance trips, null keys, and out-of-month timestamps; these are filtered/flagged in `stg_yellow_taxi` based on the `DE-101` data audit.
* **Schema drift across years:** Column casing and newly introduced fee columns are normalized in staging while raw loads use `ALLOW_FIELD_ADDITION` to prevent pipeline breakage.
* **Codespaces vs. Cloud Composer:** Running Airflow in GitHub Codespaces keeps GCP costs within the Always Free Tier while preserving production DAG patterns (Cosmos, callbacks, retries, CI/CD). In production, this would run on Cloud Composer or a containerized Airflow deployment with `git-sync`.
* **CI validation speed vs. live warehouse tests:** `.github/workflows/ci.yml` runs `ruff check` and `dbt parse` for fast, zero-cost PR validation using the encrypted `GCP_SA_KEY_JSON` secret, and can be switched to `dbt compile && dbt test` for live warehouse checks.

---

## Local Development & CI

1. **Lint Airflow DAGs:** `ruff check airflow/dags/`
2. **Generate & inspect dbt docs:** `cd dbt/analytics_project && dbt docs generate && dbt docs serve`
3. **Git workflow:** Feature branches (`feat/DE-xxx-...`) → Pull Request to `develop` (triggers GitHub Actions CI) → merge to `develop` → sync Codespace.

