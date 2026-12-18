"""Kafka CSV Producer for ADIA-12 (COVID-19 historical replay to Kafka).

Reads data/staging/covid_ingestion.csv, preserves all rows and null values,
adds ingested_at_ms, and publishes JSON records to the covid_records topic.
"""

import argparse
import csv
import json
import sys
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError, TopicAlreadyExistsError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from config.settings import CSV_PATH, KAFKA_BOOTSTRAP_SERVERS, KAFKA_TOPIC


def parse_nullable_str(value: str | None) -> str | None:
    if value is None:
        return None
    cleaned = value.strip()
    return cleaned if cleaned != "" else None


def parse_nullable_int(value: str | None) -> int | None:
    if value is None:
        return None
    cleaned = value.strip()
    return int(cleaned) if cleaned != "" else None


def row_to_message(row: dict[str, str]) -> dict:
    """Convert one CSV row into the 9-field contract payload + ingested_at_ms."""
    return {
        "country": parse_nullable_str(row["country"]),
        "code": parse_nullable_str(row["code"]),
        "continent": parse_nullable_str(row["continent"]),
        "date": parse_nullable_str(row["date"]),
        "new_cases": parse_nullable_int(row["new_cases"]),
        "new_deaths": parse_nullable_int(row["new_deaths"]),
        "total_cases": parse_nullable_int(row["total_cases"]),
        "total_deaths": parse_nullable_int(row["total_deaths"]),
        "population": parse_nullable_int(row["population"]),
        "ingested_at_ms": int(time.time() * 1000),
    }


def ensure_topic_exists(bootstrap_servers: str, topic: str) -> None:
    admin = KafkaAdminClient(
        bootstrap_servers=bootstrap_servers,
        client_id="adia12_producer_admin",
        request_timeout_ms=5000,
    )
    try:
        if topic not in admin.list_topics():
            admin.create_topics(
                new_topics=[NewTopic(name=topic, num_partitions=1, replication_factor=1)]
            )
            print(f"[Kafka] Topic '{topic}' created.")
    except TopicAlreadyExistsError:
        pass
    finally:
        admin.close()


def produce_csv(
    csv_path: Path,
    bootstrap_servers: str,
    topic: str,
    limit: int | None = None,
    rate: float = 0.0,
    log_every: int = 10000,
) -> int:
    if not csv_path.exists():
        raise FileNotFoundError(f"Prepared CSV not found: {csv_path}")

    ensure_topic_exists(bootstrap_servers, topic)

    producer = KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        linger_ms=20,
        batch_size=32768,
    )

    delay = (1.0 / rate) if rate > 0 else 0.0
    sent_count = 0
    start_time = time.time()

    print(
        f"[Producer] Starting -> csv='{csv_path}' | broker='{bootstrap_servers}' | "
        f"topic='{topic}' | limit={limit or 'ALL'} | rate={rate or 'MAX'} msg/s"
    )

    try:
        with open(csv_path, mode="r", encoding="utf-8", newline="") as f:
            reader = csv.DictReader(f)
            for row in reader:
                if limit is not None and sent_count >= limit:
                    break

                message = row_to_message(row)
                key = f"{message['country']}|{message['date']}"
                producer.send(topic, key=key, value=message)
                sent_count += 1

                if sent_count % log_every == 0:
                    elapsed = time.time() - start_time
                    print(f"[Producer] Sent {sent_count:,} records ({elapsed:.1f}s)...")

                if delay > 0:
                    time.sleep(delay)

        producer.flush()
    except KeyboardInterrupt:
        print("\n[Producer] Interrupted by user. Flushing pending messages...")
        producer.flush()
    finally:
        producer.close()

    elapsed = max(time.time() - start_time, 0.001)
    print(
        f"[Producer] Done! Sent {sent_count:,} records in {elapsed:.2f}s "
        f"({sent_count / elapsed:,.0f} msg/s)."
    )
    return sent_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="ADIA-12 COVID-19 Kafka CSV Producer")
    parser.add_argument("--csv", type=Path, default=CSV_PATH, help="Path to covid_ingestion.csv")
    parser.add_argument("--broker", default=KAFKA_BOOTSTRAP_SERVERS, help="Kafka bootstrap server")
    parser.add_argument("--topic", default=KAFKA_TOPIC, help="Target Kafka topic")
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Max number of rows to send (omit for full dataset replay)",
    )
    parser.add_argument(
        "--rate",
        type=float,
        default=0.0,
        help="Target messages per second (0 = maximum speed)",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    try:
        produce_csv(
            csv_path=args.csv,
            bootstrap_servers=args.broker,
            topic=args.topic,
            limit=args.limit,
            rate=args.rate,
        )
    except (FileNotFoundError, KafkaError) as exc:
        print(f"[Producer] ERROR: {exc}", file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    main()
