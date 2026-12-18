"""ADIA-12 — Apache Airflow DAG for the COVID-19 ingestion pipeline.

Orchestrates:
1. Verify MinIO Bronze bucket (covid-lake).
2. Replay COVID-19 CSV records to Kafka topic (covid_records).
3. Verify Bronze Parquet objects and Spark Structured Streaming checkpoints in MinIO.
4. Integration handoff point for the Silver/Gold Apache Hudi layer.
"""

from datetime import datetime, timedelta
import os
import sys
from pathlib import Path

import boto3
from airflow import DAG
from airflow.operators.python import PythonOperator

# Make project modules (config/, ingestion/) importable inside Airflow
AIRFLOW_HOME = Path("/opt/airflow")
if str(AIRFLOW_HOME) not in sys.path:
    sys.path.insert(0, str(AIRFLOW_HOME))

from config.settings import (
    BRONZE_PATH,
    CSV_PATH,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    MINIO_ACCESS_KEY,
    MINIO_BUCKET,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
)
from ingestion.producer import produce_csv


def _get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def verify_minio_bronze_bucket() -> None:
    """Ensure the MinIO covid-lake bucket exists and is reachable."""
    s3 = _get_s3_client()
    buckets = [b["Name"] for b in s3.list_buckets().get("Buckets", [])]
    if MINIO_BUCKET not in buckets:
        s3.create_bucket(Bucket=MINIO_BUCKET)
        print(f"[Airflow] Created MinIO bucket '{MINIO_BUCKET}'.")
    else:
        print(f"[Airflow] MinIO bucket '{MINIO_BUCKET}' is ready.")


def produce_covid_records_to_kafka() -> int:
    """Publish a controlled batch (or full replay) of covid_ingestion.csv to Kafka."""
    raw_limit = os.getenv("AIRFLOW_PRODUCER_LIMIT", "500").strip()
    limit = int(raw_limit) if raw_limit and int(raw_limit) > 0 else None

    sent = produce_csv(
        csv_path=CSV_PATH,
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        topic=KAFKA_TOPIC,
        limit=limit,
        rate=0.0,
    )
    print(f"[Airflow] Published {sent} records to Kafka topic '{KAFKA_TOPIC}'.")
    return sent


def verify_bronze_parquet_objects() -> None:
    """Check that Parquet data and streaming checkpoints exist in MinIO Bronze."""
    s3 = _get_s3_client()

    bronze_objs = s3.list_objects_v2(Bucket=MINIO_BUCKET, Prefix="bronze/covid_records/").get("Contents", [])
    parquet_files = [o for o in bronze_objs if o["Key"].endswith(".parquet")]

    checkpoint_objs = s3.list_objects_v2(
        Bucket=MINIO_BUCKET, Prefix="checkpoints/bronze/covid_records/"
    ).get("Contents", [])

    print(f"[Airflow] Bronze Parquet files found : {len(parquet_files)}")
    print(f"[Airflow] Checkpoint metadata files  : {len(checkpoint_objs)}")

    if not parquet_files:
        raise RuntimeError(
            "No Parquet files found in MinIO Bronze yet. "
            "Run ingestion/streaming_to_bronze.py inside adia12-spark-jupyter first."
        )


def handoff_to_silver_hudi() -> None:
    """Integration point for downstream Silver/Gold Apache Hudi Spark jobs."""
    print(f"[Airflow] Bronze layer ready for Silver Hudi processing at: {BRONZE_PATH}")
    print("[Airflow] Downstream contract: filter continent IS NOT NULL | key=(code, date) | precombine=ingested_at_ms | partition=year_month")


default_args = {
    "owner": "adia12",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="adia12_covid_ingestion_pipeline",
    description="Orchestrate ADIA-12 COVID-19 ingestion (CSV -> Kafka -> MinIO Bronze -> Silver handoff)",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule=None,  # Manual trigger for demos; switch to "@daily" for scheduled runs
    catchup=False,
    tags=["adia12", "covid", "ingestion", "bronze"],
) as dag:
    t1_verify_minio = PythonOperator(
        task_id="verify_minio_bronze_bucket",
        python_callable=verify_minio_bronze_bucket,
    )

    t2_produce_kafka = PythonOperator(
        task_id="produce_covid_records_to_kafka",
        python_callable=produce_covid_records_to_kafka,
    )

    t3_verify_bronze = PythonOperator(
        task_id="verify_bronze_parquet_objects",
        python_callable=verify_bronze_parquet_objects,
    )

    t4_silver_handoff = PythonOperator(
        task_id="handoff_to_silver_hudi",
        python_callable=handoff_to_silver_hudi,
    )

    t1_verify_minio >> t2_produce_kafka >> t3_verify_bronze >> t4_silver_handoff
