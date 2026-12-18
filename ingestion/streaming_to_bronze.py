"""Spark Structured Streaming consumer: Kafka (covid_records) -> MinIO Bronze (Parquet).

Run inside the Spark container with spark-submit:
    docker exec adia12-spark-jupyter /usr/local/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262 /home/jovyan/work/ingestion/streaming_to_bronze.py --mode batch
"""

import argparse
import sys
from pathlib import Path

import pyspark
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import LongType, StringType, StructField, StructType

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import (
    BRONZE_PATH,
    CHECKPOINT_PATH,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    MINIO_ACCESS_KEY,
    MINIO_ENDPOINT,
    MINIO_SECRET_KEY,
)


COVID_SCHEMA = StructType([
    StructField("country", StringType(), True),
    StructField("code", StringType(), True),
    StructField("continent", StringType(), True),
    StructField("date", StringType(), True),
    StructField("new_cases", LongType(), True),
    StructField("new_deaths", LongType(), True),
    StructField("total_cases", LongType(), True),
    StructField("total_deaths", LongType(), True),
    StructField("population", LongType(), True),
    StructField("ingested_at_ms", LongType(), True),
])


def build_spark_session() -> SparkSession:
    spark_version = pyspark.__version__
    packages = ",".join([
        f"org.apache.spark:spark-sql-kafka-0-10_2.12:{spark_version}",
        "org.apache.hadoop:hadoop-aws:3.3.4",
        "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    ])

    spark = (
        SparkSession.builder
        .appName("ADIA12_Streaming_Kafka_To_Bronze")
        .config("spark.jars.packages", packages)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_streaming(mode: str, trigger_interval: str) -> None:
    spark = build_spark_session()
    print(
        f"[Streaming] Spark {spark.version} | mode='{mode}' | "
        f"kafka='{KAFKA_BOOTSTRAP_SERVERS}/{KAFKA_TOPIC}' -> bronze='{BRONZE_PATH}'"
    )

    raw_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_df = (
        raw_df
        .select(from_json(col("value").cast("string"), COVID_SCHEMA).alias("data"))
        .filter(col("data").isNotNull())
        .select("data.*")
    )

    writer = (
        parsed_df.writeStream
        .format("parquet")
        .outputMode("append")
        .option("path", BRONZE_PATH)
        .option("checkpointLocation", CHECKPOINT_PATH)
    )

    if mode == "batch":
        query = writer.trigger(availableNow=True).start()
    else:
        query = writer.trigger(processingTime=trigger_interval).start()

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n[Streaming] Stopping stream gracefully...")
        query.stop()
    finally:
        if query.lastProgress:
            print(
                f"[Streaming] Last batch_id={query.lastProgress['batchId']} | "
                f"numInputRows={query.lastProgress['numInputRows']}"
            )
        spark.stop()
        print("[Streaming] SparkSession stopped.")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ADIA-12 Spark Structured Streaming to MinIO Bronze")
    parser.add_argument(
        "--mode",
        choices=["batch", "continuous"],
        default="batch",
        help="'batch' processes all available Kafka offsets and exits; 'continuous' runs indefinitely",
    )
    parser.add_argument(
        "--interval",
        default="5 seconds",
        help="Micro-batch interval for continuous mode (default: '5 seconds')",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_streaming(mode=args.mode, trigger_interval=args.interval)


if __name__ == "__main__":
    main()
