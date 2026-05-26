# Trade Lakehouse Pipeline

A lightweight end-to-end data engineering project demonstrating a modern **Lakehouse architecture** for financial trade data — from real-time ingestion through to curated, quality-checked datasets.

Built to showcase core data engineering skills: streaming ingestion, distributed batch processing, layered data modelling, data quality controls, and CI/CD automation.

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────────┐
│                         TRADE LAKEHOUSE                             │
│                                                                     │
│  ┌──────────────┐    ┌─────────┐    ┌──────────────────────────┐   │
│  │ Trade        │    │         │    │  RAW ZONE                │   │
│  │ Producer     │───▶│  Kafka  │───▶│  (JSON → Parquet)        │   │
│  │ (Python)     │    │  Topic  │    │  Partitioned by date     │   │
│  └──────────────┘    └─────────┘    └────────────┬─────────────┘   │
│                                                  │                  │
│                                            PySpark Job              │
│                                         (Schema enforcement,        │
│                                          Deduplication,             │
│                                          Quarantine)                │
│                                                  │                  │
│                                    ┌─────────────▼─────────────┐   │
│                                    │  REFINED ZONE             │   │
│                                    │  (Typed, clean Parquet)   │   │
│                                    │  Partitioned by trade_date│   │
│                                    └─────────────┬─────────────┘   │
│                                                  │                  │
│                                         Quality Gate               │
│                                      (Nulls, dupes, ranges,        │
│                                       reconciliation)               │
│                                                  │                  │
│                                    ┌─────────────▼─────────────┐   │
│                                    │  QUARANTINE               │   │
│                                    │  (Invalid records logged) │   │
│                                    └───────────────────────────┘   │
└─────────────────────────────────────────────────────────────────────┘
```

## Tech Stack

| Layer | Technology |
|---|---|
| Streaming | Apache Kafka |
| Batch processing | Apache Spark (PySpark) |
| Storage format | Apache Parquet |
| Data quality | Custom quality gate (pytest-compatible) |
| CI/CD | GitHub Actions |
| Language | Python 3.11 |

---

## Project Structure

```
trade-lakehouse/
├── producer/
│   └── trade_producer.py      # Kafka producer — publishes mock trade events
├── consumer/
│   └── raw_consumer.py        # Kafka consumer — lands raw events as Parquet
├── spark/
│   └── transform.py           # PySpark job — raw → refined (clean, typed, deduped)
├── quality/
│   └── quality_checks.py      # Data quality gate — runs against refined layer
├── tests/
│   └── generate_test_data.py  # Offline data generator for CI (no Kafka needed)
├── data/
│   ├── raw/                   # Raw zone — partitioned Parquet
│   ├── refined/               # Refined zone — partitioned Parquet
│   └── quarantine/            # Invalid records
├── docker-compose.yml         # Kafka + Zookeeper
├── requirements.txt
└── .github/workflows/ci.yml   # CI pipeline
```

---

## Lakehouse Layers

| Zone | Description | Format |
|---|---|---|
| **Raw** | Exact copy of Kafka events, no transformation | Parquet, partitioned by `ingest_date` |
| **Refined** | Schema-enforced, deduplicated, enriched with `notional_value` | Parquet, partitioned by `trade_date` |
| **Quarantine** | Records that failed validation, preserved for investigation | Parquet |

This mirrors the **Bronze / Silver / Gold** (or Raw / Refined / Curated) pattern used in production Lakehouse architectures.

---

## Running Locally

### Prerequisites
- Docker & Docker Compose
- Python 3.11+
- Java 11+ (required by PySpark)

### 1. Start Kafka

```bash
docker-compose up -d
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

### 3. Produce trade events

```bash
python producer/trade_producer.py
```

### 4. Consume and land raw data

```bash
python consumer/raw_consumer.py
```

### 5. Run PySpark transformation (raw → refined)

```bash
python spark/transform.py
```

### 6. Run data quality checks

```bash
python quality/quality_checks.py
```

---

## CI Pipeline

Every push to `main` or `develop` triggers:

1. **Data generation** — offline test dataset (no Kafka required)
2. **Spark transformation** — raw → refined
3. **Quality gate** — all checks must pass for the build to succeed
4. **Lint** — code quality check via `ruff`

See `.github/workflows/ci.yml`.

---

## Key Data Engineering Concepts Demonstrated

- **Streaming ingestion** via Kafka with partitioned Parquet landing
- **Schema enforcement** — explicit schema applied at read time, never inferred
- **Deduplication** using a window function on `trade_id`
- **Quarantine pattern** — bad records separated, not silently dropped
- **Partitioning strategy** — raw by `ingest_date`, refined by `trade_date`
- **Notional value derivation** — enrichment in the transformation layer
- **Row count reconciliation** — raw vs refined retention rate check
- **CI-integrated quality gate** — pipeline fails if data quality drops

---

## Potential Extensions

- Add an Apache Iceberg table format layer on top of refined Parquet (time travel, schema evolution)
- Add a Snowflake or DuckDB curated layer for SQL consumers
- Implement SCD Type 2 for trader dimension (historical state tracking)
- Add a Streamlit dashboard over the curated layer
