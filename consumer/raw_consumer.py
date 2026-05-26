"""
raw_consumer.py
Consumes trade events from Kafka and lands them as raw Parquet files
partitioned by date — the first layer of the Lakehouse (raw zone).
"""

import json
import os
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaConsumer

KAFKA_BROKER = "localhost:9092"
TOPIC = "raw-trades"
RAW_OUTPUT_DIR = "data/raw"
BATCH_SIZE = 100  # flush to Parquet every N records


def consume(max_messages: int = 500):
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="raw-consumer-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        consumer_timeout_ms=5000,  # stop if no new messages for 5s
    )

    buffer = []
    total = 0

    print(f"Consuming from topic '{TOPIC}'...")
    for message in consumer:
        buffer.append(message.value)
        total += 1

        if len(buffer) >= BATCH_SIZE:
            _flush(buffer)
            buffer.clear()

        if total >= max_messages:
            break

    if buffer:
        _flush(buffer)

    consumer.close()
    print(f"Consumed {total} messages. Raw data written to '{RAW_OUTPUT_DIR}/'")


def _flush(records: list):
    """Write a batch of records to a date-partitioned Parquet file."""
    df = pd.DataFrame(records)
    df["ingest_date"] = datetime.now(timezone.utc).strftime("%Y-%m-%d")

    partition_path = os.path.join(
        RAW_OUTPUT_DIR,
        f"date={df['ingest_date'].iloc[0]}",
    )
    os.makedirs(partition_path, exist_ok=True)

    ts = datetime.now(timezone.utc).strftime("%H%M%S%f")
    filepath = os.path.join(partition_path, f"trades_{ts}.parquet")
    df.to_parquet(filepath, index=False, engine="pyarrow")
    print(f"  Flushed {len(records)} records → {filepath}")


if __name__ == "__main__":
    consume()
