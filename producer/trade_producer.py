"""
trade_producer.py
Simulates a stream of financial trade events and publishes them to a Kafka topic.
"""

import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer

KAFKA_BROKER = "localhost:9092"
TOPIC = "raw-trades"

SYMBOLS = ["AAPL", "GOOGL", "MSFT", "AMZN", "GS", "JPM", "BAC", "TSLA"]
TRADERS = [f"TRADER_{i:03d}" for i in range(1, 21)]
SIDES = ["BUY", "SELL"]


def generate_trade() -> dict:
    symbol = random.choice(SYMBOLS)
    return {
        "trade_id": str(uuid.uuid4()),
        "symbol": symbol,
        "side": random.choice(SIDES),
        "quantity": random.randint(10, 10_000),
        "price": round(random.uniform(50.0, 800.0), 2),
        "trader_id": random.choice(TRADERS),
        "exchange": random.choice(["NYSE", "NASDAQ", "LSE"]),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        # Intentionally inject ~5% dirty data to demo quality checks later
        "status": random.choices(
            ["EXECUTED", "PENDING", "CANCELLED", None],
            weights=[85, 10, 4, 1]
        )[0],
    }


def main(n_events: int = 500, delay_ms: int = 50):
    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    print(f"Publishing {n_events} trade events to topic '{TOPIC}'...")
    for i in range(n_events):
        trade = generate_trade()
        producer.send(TOPIC, value=trade)
        if (i + 1) % 100 == 0:
            print(f"  Sent {i + 1}/{n_events} events")
        time.sleep(delay_ms / 1000)

    producer.flush()
    producer.close()
    print("Done.")


if __name__ == "__main__":
    main()
