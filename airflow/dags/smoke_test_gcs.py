from datetime import datetime

from airflow.providers.google.cloud.operators.gcs import GCSListObjectsOperator

from airflow import DAG

with DAG(
    dag_id="smoke_test_gcs",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["nyc-taxi", "smoke-test", "DE-103"],
) as dag:
    list_staging_bucket = GCSListObjectsOperator(
        task_id="list_staging_bucket",
        bucket="gajay-airflow-staging-2026",
        gcp_conn_id="google_cloud_default",
    )