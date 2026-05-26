"""
transform.py
PySpark job: Raw zone → Refined zone

Applies:
  - Schema enforcement & type casting
  - Deduplication on trade_id
  - Null / invalid record filtering (with quarantine)
  - Derived columns (notional value, trade date)
  - Output as partitioned Parquet (refined zone)

This mirrors a real Lakehouse transformation stage.
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

RAW_INPUT = "data/raw"
REFINED_OUTPUT = "data/refined"
QUARANTINE_OUTPUT = "data/quarantine"

# Enforce explicit schema — never trust raw data implicitly
TRADE_SCHEMA = StructType([
    StructField("trade_id",   StringType(),    nullable=False),
    StructField("symbol",     StringType(),    nullable=False),
    StructField("side",       StringType(),    nullable=False),
    StructField("quantity",   LongType(),   nullable=False),
    StructField("price",      DoubleType(),    nullable=False),
    StructField("trader_id",  StringType(),    nullable=False),
    StructField("exchange",   StringType(),    nullable=True),
    StructField("timestamp",  StringType(),    nullable=False),
    StructField("status",     StringType(),    nullable=True),
    StructField("ingest_date", StringType(),   nullable=True),
])


def run():
    spark = (
        SparkSession.builder
        .appName("TradeLakehouse-RawToRefined")
        .config("spark.sql.shuffle.partitions", "4")  # keep small for local runs
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("Reading raw Parquet data...")
    raw_df = spark.read.schema(TRADE_SCHEMA).parquet(RAW_INPUT)
    raw_count = raw_df.count()
    print(f"  Raw records loaded: {raw_count:,}")

    # ── 1. Cast & enrich ──────────────────────────────────────────────────────
    enriched = (
        raw_df
        .withColumn("timestamp", F.to_timestamp("timestamp"))
        .withColumn("trade_date", F.to_date("timestamp"))
        .withColumn("notional_value", F.round(F.col("quantity") * F.col("price"), 2))
        .withColumn("symbol", F.upper(F.trim(F.col("symbol"))))
        .withColumn("side",   F.upper(F.trim(F.col("side"))))
    )

    # ── 2. Separate valid vs quarantine records ───────────────────────────────
    valid_condition = (
        F.col("trade_id").isNotNull()
        & F.col("symbol").isNotNull()
        & F.col("price").isNotNull()
        & (F.col("price") > 0)
        & F.col("quantity").isNotNull()
        & (F.col("quantity") > 0)
        & F.col("side").isin("BUY", "SELL")
        & F.col("timestamp").isNotNull()
    )

    valid_df      = enriched.filter(valid_condition)
    quarantine_df = enriched.filter(~valid_condition).withColumn(
        "quarantine_reason", F.lit("failed_validation")
    )

    quarantine_count = quarantine_df.count()
    if quarantine_count > 0:
        print(f"  Quarantining {quarantine_count:,} invalid records → {QUARANTINE_OUTPUT}")
        quarantine_df.write.mode("append").parquet(QUARANTINE_OUTPUT)

    # ── 3. Deduplicate on trade_id (keep latest by timestamp) ─────────────────
    from pyspark.sql.window import Window
    window = Window.partitionBy("trade_id").orderBy(F.col("timestamp").desc())
    deduped = (
        valid_df
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    dupe_count = valid_df.count() - deduped.count()
    print(f"  Duplicates removed: {dupe_count:,}")

    # ── 4. Write refined output partitioned by trade_date ─────────────────────
    final_cols = [
        "trade_id", "symbol", "side", "quantity", "price",
        "notional_value", "trader_id", "exchange",
        "timestamp", "trade_date", "status", "ingest_date",
    ]
    refined_df = deduped.select(final_cols)

    refined_df.write \
        .mode("overwrite") \
        .partitionBy("trade_date") \
        .parquet(REFINED_OUTPUT)

    print(f"  Refined records written: {deduped.count():,} → {REFINED_OUTPUT}/")

    # ── 5. Print quick summary ─────────────────────────────────────────────────
    print("\n── Refined layer summary ──")
    refined_df.groupBy("symbol", "side") \
        .agg(
            F.count("*").alias("trade_count"),
            F.round(F.sum("notional_value"), 2).alias("total_notional"),
        ) \
        .orderBy(F.col("total_notional").desc()) \
        .show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    run()
