## 1. Schema Drift, Casing & Evolution Strategy (`DE-101.2`)
* **Discovery Proof (`2024-01` vs. `2025-01`):** DuckDB schema diff (`audit/run_audit.py`) confirmed:
  * `cbd_congestion_fee` (`DOUBLE`): `MISSING` in `2024-01` → **ADDED** in `2025-01`.
  * Historical risk: NYC TLC drops have shifted casing on `airport_fee` vs. `Airport_fee` in earlier years.

### Decision: Option C — Additive Schema Evolution + Strict `snake_case` Standardization
* **Bronze (`raw_dev`):** Enable `schema_update_options=['ALLOW_FIELD_ADDITION']` on `GCSToBigQueryOperator` (`DE-105.3`) so new upstream columns land without failing the load job.
* **Silver (`staging_dev`):** Explicitly list and alias all columns to lowercase `snake_case` in `stg_yellow_taxi.sql` (`DE-106.3`), never using `SELECT *`. Apply `COALESCE(cbd_congestion_fee, 0.0)` and `COALESCE(airport_fee, 0.0)` so missing historical fees default cleanly to `0.0`.
* **Trade-off Accepted:** Pre-2025 rows carry `0.0` for `cbd_congestion_fee` instead of `NULL`. This prevents `NULL` propagation in revenue sums while preserving historical accuracy through documentation.

### Alternatives Considered & Rejected
| Option | Why It Was Rejected |
| :--- | :--- |
| **Option A: Strict Schema (Reject on Drift)** | Causes unnecessary pipeline outages whenever NYC TLC introduces a new fee or column, delaying SLAs even when the change is purely additive and non-breaking. |
| **Option B: Drop New Columns on Load** | Permanently loses financial data (`cbd_congestion_fee`) that already contributes to `total_amount`, causing revenue reconciliation mismatches between itemized fees and totals. |

## 2. Data Quality & Anomaly Handling Strategy (`DE-101.3`)

### Philosophy: Preserve & Flag (Zero Silent Drops)
Rather than silently dropping anomalous rows in Silver or hard-failing the pipeline on known upstream quirks, **100% of valid-period source records are preserved** in `staging_dev.stg_yellow_taxi` with explicit boolean quality flags. This guarantees exact financial reconciliation against raw NYC TLC Parquet totals while enabling clean downstream filtering in Gold (`marts_dev`).

### Evidence-Backed Decision Matrix (`2025-01` Diagnostic Proof)
Root causes were verified by slicing anomalous rows in DuckDB (`audit/diagnose_anomalies.py` → `audit/diagnostics/*.csv`):

| Anomaly Group | Volume (`2025-01`) | Root Cause / Business Context | Strategy | Flag / Handling in Silver |
| :--- | :--- | :--- | :--- | :--- |
| **Out-of-month pickups** | `22` rows (`18` in `2024-01`) | Stray timestamps going back to `2002-12-31` and spilling slightly into the next month. | **Quarantine Side-Car** (route to `stg_yellow_taxi_quarantine` to avoid stray BigQuery partitions back to 2002). | `is_out_of_month_pickup` |
| **Negative fares / totals** | `144,118` rows | Append-only double-entry accounting: `84,822` are `payment_type = 0` flex-fare/promotional adjustments (avg `-$4.57`); `37,405` are `payment_type = 4` disputes; `8,075` are `payment_type = 3` no-charge. Overwriting to `0` would overstate net revenue. | **Keep & Flag** (preserve negative values so `SUM()` equals true net revenue). | `is_negative_fare` |
| **Zero / negative distance** | `90,893` rows | Mixed causes: `RatecodeID = 5` negotiated flat fares (`10,689` rows, avg `$51.70`), `RatecodeID = 2` JFK flat rate (`2,989`, avg `$35.58`), `RatecodeID IS NULL` (`51,983`, 80% positive fares), and `RatecodeID = 1` likely accidental meter-on/off drops (`21,761`, avg `$5.97`). | **Keep & Flag** (use `SAFE_DIVIDE(fare_amount, NULLIF(trip_distance, 0))` for `fare_per_mile` in Gold). | `is_zero_or_neg_distance` |
| **Null / zero `passenger_count`** | `564,805` rows (`16.3%`) | Over 95% (`540,149`) are structural `NULL`s on `payment_type = 0` (automated/promotional/flex-fare records where passenger count is not applicable). Remainder are drivers leaving the meter default at `0`. | **Keep & Flag** | `is_missing_passenger_count` |

### Composite Analytics-Readiness Flag (Single Source of Truth)
To prevent different BI dashboards from writing inconsistent `WHERE` clauses, `stg_yellow_taxi` exposes one composite flag:
* **`is_valid_trip_metric`** (`BOOLEAN`): `TRUE` when `trip_distance > 0`, `fare_amount >= 0`, and `is_out_of_month_pickup = FALSE`.
  * **Finance / Revenue Reconciliation:** `SUM(total_amount)` across **all** rows (captures refunds, disputes, and adjustments).
  * **Trip Efficiency / Operations KPIs:** Filter `WHERE is_valid_trip_metric = TRUE` (prevents negative reversals or zero-distance rows from skewing averages).

### Automated Threshold Monitoring (`DE-108.1`)
* **`severity: warn`:** If `is_missing_passenger_count` exceeds **20%** of the batch (baseline is `16.3%` in `2025-01`).
* **`severity: error` (Hard Fail):** If `total_rows == 0` or `out_of_month_pickups > 1%` of the batch (indicates an empty or wrong monthly file upload).

### Alternatives Considered & Rejected
| Option | Why It Was Rejected |
| :--- | :--- |
| **Drop Anomalies in Silver** | Silently erases ~16% of trips (`passenger_count IS NULL`), real refunds/disputes, and `$51.70` avg flat-rate rides—breaking revenue reconciliation against raw TLC totals. |
| **Overwrite Negative Fares to `0`** | Breaks double-entry accounting by leaving original positive charges intact without their offsetting refunds/adjustments, overstating net revenue. |
| **Hard Fail Pipeline on Any Anomaly** | Causes constant alert fatigue and SLA breaches because these anomalies are structural, recurring upstream behaviors present in every monthly TLC drop. |

## 3. Fact Grain, Surrogate Key & Idempotency Strategy (`DE-101.4`)

* **Table Grain:** One row per unique Yellow Taxi trip record (no native `trip_id` exists in source Parquet files).
* **Surrogate Key (`trip_sk`):**
  * **Approach:** Canonical full-row hash across all explicitly listed natural business columns (excluding metadata: `_ingested_at`, `_source_file`).
  * **Type & Format Guardrails:** Cast/round numeric columns deterministically (e.g., `FORMAT('%.2f', ROUND(col, 2))` or `NUMERIC`) and coalesce additive drift columns (`COALESCE(cbd_congestion_fee, 0.0)`) before hashing so future schema drift never breaks historical keys.
  * **Hash Function:** BigQuery-native `FARM_FINGERPRINT(...)` (`INT64`, 8 bytes for optimal join/storage efficiency) or `dbt_utils.generate_surrogate_key` with null-safe sentinels.
* **Deduplication (Silver — `staging_dev`):**
  * Raw Bronze (`raw_dev`) remains lossless. Silver enforces uniqueness via:
    `QUALIFY ROW_NUMBER() OVER (PARTITION BY trip_sk ORDER BY _ingested_at DESC, _source_file DESC) = 1`
  * Track Bronze-to-Silver row-drop count per partition (`severity: warn` if dedupe drops > 0.1%).
* **Append-Only Partition Idempotency (No `MERGE` / `UPSERT`):**
  * **Bronze (`raw_dev`):** Partition-scoped `WRITE_TRUNCATE` on the target batch partition (`DE-105.2`).
  * **Gold (`marts_dev`):** dbt `incremental_strategy='insert_overwrite'` on the partition date (`DE-107.2`)—avoiding costly row-level `MERGE` scans while guaranteeing safe retries and historical backfills.
* **Contract Enforcement:** `unique` and `not_null` dbt tests on `trip_sk` (`DE-106.5`, `DE-108.1`).

### Alternatives Considered & Rejected
| Option | Why It Was Rejected |
| :--- | :--- |
| **Subset Hash (7 columns)** | Risks hash collisions on flat-rate airport trips (`RatecodeID = 2`) with identical pickup/dropoff zones, fares, and timestamps. |
| **Row-Level `MERGE` / `UPSERT`** | Unnecessarily expensive in BigQuery for an immutable, append-only transactional fact table that arrives in discrete monthly batch drops. |
| **Auto-increment / `GENERATE_UUID()`** | Non-deterministic; re-running a month generates new IDs and breaks idempotency. |

## 4. Target Star Schema & BigQuery Physical Optimization (`DE-101.5`)

### Gold Layer Star Schema (`marts_dev`)
* **Fact Table:** `fct_trips` (incremental, `insert_overwrite`) — one row per unique trip, joined to dimensions with derived metrics (trip duration, fare per mile, tip %).
* **Dimension Tables:** `dim_zones` (from `taxi_zone_lookup.csv`), `dim_payment_types` (seed), `dim_vendors` (seed).
* **Executive BI Mart:** `mart_daily_borough_revenue` (pre-aggregated daily borough KPIs).

### Medallion Partitioning & Clustering Strategy
| Layer / Table | Partition Key | Cluster Keys | Engineering Rationale |
| :--- | :--- | :--- | :--- |
| **Bronze** (`raw_dev.yellow_taxi_raw`) | `batch_month_date` (Monthly) | None | Lossless raw storage; prevents stray `2002-12-31` partitions while enabling safe partition-scoped `WRITE_TRUNCATE` in Airflow (`DE-105.2`). |
| **Silver** (`staging_dev.stg_yellow_taxi`) | View / Unpartitioned | — | Routes out-of-month timestamps to `stg_yellow_taxi_quarantine` so zero rows are silently dropped and downstream Gold stays clean. |
| **Gold** (`marts_dev.fct_trips`) | `DATE(pickup_datetime)` (Daily) | `pickup_location_id, payment_type` | Matches natural BI date-filter UX for maximum partition pruning; clustering accelerates borough/zone and credit-vs-cash tip queries (`DE-107.3`). |

### Alternatives Considered & Rejected
| Option | Why It Was Rejected |
| :--- | :--- |
| **Partition Gold on `batch_month_date` + Filter in Silver** | Worst of both worlds: removes the stray-partition risk in Silver yet keeps an unnatural monthly partition key in Gold, hurting single-day query pruning and BI tool UX. |
| **Partition Raw/Gold directly on unfiltered `DATE(pickup_datetime)`** | Creates stray historical partitions back to `2002-12-31`, risking BigQuery's 4,000-partition-per-table limit and unintended overwrites during `insert_overwrite`. |


## 5. SLAs, Operational Cadence & Known Business Caveats (`DE-101.5`)

### Pipeline Cadence & Backfill Strategy
* **Schedule:** Monthly batch ingestion aligned with NYC TLC's official release schedule (typically published with a 1–2 month lag).
* **Parameterization:** Airflow DAG is parameterized via `{{ logical_date }}` / `{{ ds }}` (`DE-104.3`) so any historical month can be cleanly backfilled or re-run without code changes.
* **Bronze Storage Lifecycle:** Raw Parquet files in GCS (`gs://<bucket>/raw/yellow_taxi/dt=YYYY-MM/`) are retained with a **7-day lifecycle deletion rule** (`DE-102.3`) to stay strictly within the GCP Always Free Tier (5 GB limit), while BigQuery `raw_dev` serves as the durable system of record.

### Service Level Agreements (SLAs) & Failure Handling
| Operational Dimension | Target / Policy | Implementation |
| :--- | :--- | :--- |
| **Freshness SLA** | Target month loaded & transformed within **24 hours** of upstream TLC file availability. | dbt source freshness checks (`DE-106.2`) + Airflow SLA miss notifications (`DE-108.2`). |
| **Retry Policy** | **3 retries** with exponential backoff (HTTP timeouts + transient GCP errors). | Airflow DAG `default_args` + Python download helper (`DE-104.1`, `DE-108.2`). |
| **Failure Alerting** | Immediate notification on task failure, empty file upload (`0` bytes), or `error`-level dbt test failure. | Airflow `on_failure_callback` (email/Slack webhook or structured Cloud Logging) (`DE-108.2`). |
| **CI/CD Gate** | Every Pull Request to `develop` must pass linting and `dbt compile` / `dbt test`. | GitHub Actions (`.github/workflows/ci.yml`) (`DE-108.3`). |

### Known Business Caveats & Analytical Blind Spots
1. **Cash Tips Blind Spot (`tip_amount`):** Cash tips are **not** captured in NYC TLC Yellow Taxi data—`tip_amount` and `total_amount` only include **credit card tips**. Any tip-percentage KPI or dashboard **must** filter to `payment_type = 1` (Credit Card).
2. **`cbd_congestion_fee` Effective Date:** Values of `0.0` prior to `2025-01` represent "fee not yet in effect" (defaulted via `COALESCE` in Silver), not a `$0.00` fee waiver.
3. **Structural `NULL` Passengers (`payment_type = 0`):** Missing `passenger_count` values on automated/flex-fare rides (`16.3%` in `2025-01`) are expected upstream behavior. Passenger-per-trip KPIs must filter `WHERE is_missing_passenger_count = FALSE`.