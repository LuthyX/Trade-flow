"""
generate_test_data.py
Generates sample raw Parquet data without needing Kafka running.
Used by the CI pipeline to test the Spark transform and quality checks
in isolation — this is how you'd test data pipelines in a real team.
"""

import os
import random
import uuid
from datetime import datetime, timezone

import pandas as pd

OUTPUT_DIR = "data/raw/date=2026-01-15"
os.makedirs(OUTPUT_DIR, exist_ok=True)

SYMBOLS  = ["AAPL", "GOOGL", "MSFT", "AMZN", "GS", "JPM", "BAC", "TSLA"]
TRADERS  = [f"TRADER_{i:03d}" for i in range(1, 21)]
SIDES    = ["BUY", "SELL"]
STATUSES = ["EXECUTED", "PENDING", "CANCELLED"]

random.seed(42)  # reproducible for CI

records = []
for _ in range(300):
    records.append({
        "trade_id":    str(uuid.uuid4()),
        "symbol":      random.choice(SYMBOLS),
        "side":        random.choice(SIDES),
        "quantity":    random.randint(10, 10_000),
        "price":       round(random.uniform(50.0, 800.0), 2),
        "trader_id":   random.choice(TRADERS),
        "exchange":    random.choice(["NYSE", "NASDAQ", "LSE"]),
        "timestamp":   datetime.now(timezone.utc).isoformat(),
        "status":      random.choice(STATUSES),
        "ingest_date": "2026-01-15",
    })

# Inject a few intentionally dirty rows to exercise the quality checks
dirty = [
    {**records[0], "trade_id": records[0]["trade_id"]},  # duplicate
    {**records[1], "price": -5.0},                        # bad price
    {**records[2], "side": "UNKNOWN"},                    # bad side
]
records.extend(dirty)

df = pd.DataFrame(records)
path = os.path.join(OUTPUT_DIR, "trades_test.parquet")
df.to_parquet(path, index=False, engine="pyarrow")
print(f"Generated {len(df)} test records → {path}")
