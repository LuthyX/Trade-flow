"""
quality_checks.py
Data quality gate on the refined Parquet layer.

Checks:
  - Row count reconciliation (raw vs refined drop rate)
  - Null checks on critical columns
  - Price & quantity range validation
  - Duplicate trade_id detection
  - Side enum constraint

Exit code 0 = all checks pass (used by CI/CD pipeline).
Exit code 1 = one or more checks failed.
"""

import sys

import pandas as pd

REFINED_PATH = "data/refined"
RAW_PATH = "data/raw"

CHECKS_PASSED = []
CHECKS_FAILED = []


def check(name: str, condition: bool, detail: str = ""):
    if condition:
        CHECKS_PASSED.append(name)
        print(f"  ✅ PASS  {name}")
    else:
        CHECKS_FAILED.append(name)
        print(f"  ❌ FAIL  {name}" + (f" — {detail}" if detail else ""))


def run():
    print("Loading refined data...")
    try:
        refined = pd.read_parquet(REFINED_PATH)
    except Exception as e:
        print(f"Could not load refined data: {e}")
        sys.exit(1)

    print(f"  Refined row count: {len(refined):,}\n")
    print("Running quality checks...\n")

    # ── 1. Row count: refined should be ≥80% of raw (allow for quarantine) ───
    try:
        raw = pd.read_parquet(RAW_PATH)
        raw_count = len(raw)
        retention_rate = len(refined) / raw_count if raw_count else 0
        check(
            "Row count retention ≥ 80%",
            retention_rate >= 0.80,
            f"Retained {retention_rate:.1%} ({len(refined):,}/{raw_count:,})",
        )
    except Exception:
        print("  ⚠️  SKIP  Row count reconciliation — raw data unavailable")

    # ── 2. No nulls in critical columns ───────────────────────────────────────
    critical_cols = ["trade_id", "symbol", "side", "price", "quantity", "timestamp"]
    for col in critical_cols:
        null_count = refined[col].isna().sum()
        check(f"No nulls in '{col}'", null_count == 0, f"{null_count:,} nulls found")

    # ── 3. Price > 0 ──────────────────────────────────────────────────────────
    bad_price = (refined["price"] <= 0).sum()
    check("Price > 0", bad_price == 0, f"{bad_price:,} records with price ≤ 0")

    # ── 4. Quantity > 0 ───────────────────────────────────────────────────────
    bad_qty = (refined["quantity"] <= 0).sum()
    check("Quantity > 0", bad_qty == 0, f"{bad_qty:,} records with quantity ≤ 0")

    # ── 5. Side enum ──────────────────────────────────────────────────────────
    valid_sides = {"BUY", "SELL"}
    bad_sides = (~refined["side"].isin(valid_sides)).sum()
    check("Side is BUY or SELL", bad_sides == 0, f"{bad_sides:,} invalid side values")

    # ── 6. No duplicate trade_ids ─────────────────────────────────────────────
    dupe_count = refined["trade_id"].duplicated().sum()
    check("No duplicate trade_ids", dupe_count == 0, f"{dupe_count:,} duplicates found")

    # ── 7. Notional value consistency ────────────────────────────────────────
    if "notional_value" in refined.columns:
        expected = (refined["quantity"] * refined["price"]).round(2)
        mismatch = (abs(refined["notional_value"] - expected) > 0.01).sum()
        check(
            "Notional value = quantity × price",
            mismatch == 0,
            f"{mismatch:,} mismatches",
        )

    # ── Summary ───────────────────────────────────────────────────────────────
    print(f"\n{'─'*45}")
    print(f"  Checks passed : {len(CHECKS_PASSED)}")
    print(f"  Checks failed : {len(CHECKS_FAILED)}")
    print(f"{'─'*45}")

    if CHECKS_FAILED:
        print(f"\n🚨 Quality gate FAILED: {', '.join(CHECKS_FAILED)}")
        sys.exit(1)
    else:
        print("\n🎉 All quality checks passed.")
        sys.exit(0)


if __name__ == "__main__":
    run()
