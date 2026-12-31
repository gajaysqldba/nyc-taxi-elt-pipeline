import logging
import os
import time
from datetime import datetime, timedelta

import requests
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.hooks.gcs import GCSHook
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import (
    GCSToBigQueryOperator,
)
from common.callbacks import get_failure_notifiers
from cosmos import DbtTaskGroup, ExecutionConfig, ProfileConfig, ProjectConfig
from cosmos.profiles import GoogleCloudServiceAccountFileProfileMapping

from airflow import DAG

logger = logging.getLogger(__name__)
BUCKET_NAME = "gajay-airflow-staging-2026"
GCP_CONN_ID = "google_cloud_default"
TLC_PARQUET_BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
TAXI_ZONE_LOOKUP_URL = "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"


def _download_with_retries(url: str, local_path: str, max_retries: int = 3, timeout: int = 120):
    """Download a file with exponential backoff."""
    for attempt in range(1, max_retries + 1):
        try:
            logger.info(f"Downloading {url} (attempt {attempt}/{max_retries})...")
            with requests.get(url, stream=True, timeout=timeout) as r:
                r.raise_for_status()
                with open(local_path, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1024 * 1024):
                        if chunk:
                            f.write(chunk)
            size_bytes = os.path.getsize(local_path)
            if size_bytes == 0:
                raise ValueError(f"Downloaded file is empty: {local_path}")
            logger.info(f"Saved {local_path} ({size_bytes:,} bytes)")
            return size_bytes
        except Exception as e:
            if attempt == max_retries:
                raise
            wait = 2 ** attempt
            logger.warning(f"Attempt {attempt} failed: {e}. Retrying in {wait}s...")
            time.sleep(wait)


def ingest_yellow_taxi_to_gcs(**context):
    year_month = context["logical_date"].strftime("%Y-%m")
    filename = f"yellow_tripdata_{year_month}.parquet"
    url = f"{TLC_PARQUET_BASE_URL}/{filename}"
    local_path = f"/tmp/{filename}"
    gcs_object = f"nyc_taxi/raw/yellow_taxi/dt={year_month}/{filename}"

    try:
        _download_with_retries(url, local_path)
        hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
        hook.upload(bucket_name=BUCKET_NAME, object_name=gcs_object, filename=local_path)
        logger.info(f"Uploaded to gs://{BUCKET_NAME}/{gcs_object}")
        return gcs_object
    finally:
        if os.path.exists(local_path):
            os.remove(local_path)


def ingest_taxi_zones_to_gcs():
    filename = "taxi_zone_lookup.csv"
    local_path = f"/tmp/{filename}"
    gcs_object = f"nyc_taxi/raw/taxi_zones/{filename}"

    try:
        _download_with_retries(TAXI_ZONE_LOOKUP_URL, local_path)
        hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
        hook.upload(bucket_name=BUCKET_NAME, object_name=gcs_object, filename=local_path)
        logger.info(f"Uploaded to gs://{BUCKET_NAME}/{gcs_object}")
        return gcs_object
    finally:
        if os.path.exists(local_path):
            os.remove(local_path)


def validate_gcs_uploads(**context):
    year_month = context["logical_date"].strftime("%Y-%m")
    expected_objects = [
        f"nyc_taxi/raw/yellow_taxi/dt={year_month}/yellow_tripdata_{year_month}.parquet",
        "nyc_taxi/raw/taxi_zones/taxi_zone_lookup.csv",
    ]
    hook = GCSHook(gcp_conn_id=GCP_CONN_ID)
    for obj in expected_objects:
        if not hook.exists(bucket_name=BUCKET_NAME, object_name=obj):
            raise FileNotFoundError(f"Missing object in GCS: gs://{BUCKET_NAME}/{obj}")
        size = hook.get_size(bucket_name=BUCKET_NAME, object_name=obj)
        if not size or size <= 0:
            raise ValueError(f"Zero-byte object in GCS: gs://{BUCKET_NAME}/{obj}")
        logger.info(f"Validated gs://{BUCKET_NAME}/{obj} ({size:,} bytes)")


with DAG(
    dag_id="yellow_taxi_ingest_gcs",
    start_date=datetime(2024, 1, 1),
    schedule=None,  # Manual/backfill friendly for Free Tier dev
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "depends_on_past": False,
        "retries": 3,
        "retry_delay": timedelta(minutes=2),
        "retry_exponential_backoff": True,
        "max_retry_delay": timedelta(minutes=15),
        "on_failure_callback": get_failure_notifiers(),
    },
    tags=["nyc-taxi", "bronze", "DE-104"],
) as dag:
    download_yellow_taxi = PythonOperator(
        task_id="ingest_yellow_taxi_to_gcs",
        python_callable=ingest_yellow_taxi_to_gcs,
    )

    download_taxi_zones = PythonOperator(
        task_id="ingest_taxi_zones_to_gcs",
        python_callable=ingest_taxi_zones_to_gcs,
    )

    validate_uploads = PythonOperator(
        task_id="validate_gcs_uploads",
        python_callable=validate_gcs_uploads,
    )

    load_yellow_taxi_to_bq = GCSToBigQueryOperator(
        task_id="load_yellow_taxi_to_bq",
        bucket=BUCKET_NAME,
        source_objects=[
            "nyc_taxi/raw/yellow_taxi/dt={{ logical_date.strftime('%Y-%m') }}/yellow_tripdata_{{ logical_date.strftime('%Y-%m') }}.parquet"
        ],
        destination_project_dataset_table="de-demo-517611.raw_dev.yellow_taxi_raw${{ logical_date.strftime('%Y%m') }}",
        time_partitioning={"type": "MONTH"},  # ingestion-time partitioned by month
        source_format="PARQUET",
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
        schema_update_options=["ALLOW_FIELD_ADDITION"],
        autodetect=True,
        gcp_conn_id=GCP_CONN_ID,
    )

    load_taxi_zones_to_bq = GCSToBigQueryOperator(
        task_id="load_taxi_zones_to_bq",
        bucket=BUCKET_NAME,
        source_objects=["nyc_taxi/raw/taxi_zones/taxi_zone_lookup.csv"],
        destination_project_dataset_table="de-demo-517611.raw_dev.taxi_zones_raw",
        source_format="CSV",
        skip_leading_rows=1,
        write_disposition="WRITE_TRUNCATE",
        create_disposition="CREATE_IF_NEEDED",
        autodetect=True,
        gcp_conn_id=GCP_CONN_ID,
    )

    add_audit_columns = BigQueryInsertJobOperator(
        task_id="add_yellow_taxi_audit_columns",
        gcp_conn_id=GCP_CONN_ID,
        configuration={
            "query": {
                "query": """
                    ALTER TABLE `de-demo-517611.raw_dev.yellow_taxi_raw`
                      ADD COLUMN IF NOT EXISTS _ingested_at TIMESTAMP,
                      ADD COLUMN IF NOT EXISTS _source_file STRING;

                    UPDATE `de-demo-517611.raw_dev.yellow_taxi_raw`
                    SET
                      _ingested_at = CURRENT_TIMESTAMP(),
                      _source_file = 'gs://gajay-airflow-staging-2026/nyc_taxi/raw/yellow_taxi/dt={{ logical_date.strftime("%Y-%m") }}/yellow_tripdata_{{ logical_date.strftime("%Y-%m") }}.parquet'
                    WHERE DATE_TRUNC(DATE(_PARTITIONTIME), MONTH) = DATE('{{ logical_date.strftime("%Y-%m-01") }}');
                """,
                "useLegacySql": False,
            }
        },
    )

    dbt_profile_config = ProfileConfig(
        profile_name="analytics_project",
        target_name="dev",
        profile_mapping=GoogleCloudServiceAccountFileProfileMapping(
            conn_id=GCP_CONN_ID,
            profile_args={
                "dataset": "staging_dev",
                "location": "us-central1",
            },
        ),
    )

    dbt_transform = DbtTaskGroup(
        group_id="dbt_transform",
        project_config=ProjectConfig("/workspaces/nyc-taxi-elt-pipeline/dbt/analytics_project"),
        profile_config=dbt_profile_config,
        execution_config=ExecutionConfig(
            dbt_executable_path="/home/codespace/.python/current/bin/dbt",
        ),
    )

    [download_yellow_taxi, download_taxi_zones] >> validate_uploads
    validate_uploads >> [load_yellow_taxi_to_bq, load_taxi_zones_to_bq]
    load_yellow_taxi_to_bq >> add_audit_columns >> dbt_transform
    load_taxi_zones_to_bq >> dbt_transform


    