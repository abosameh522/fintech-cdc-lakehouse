"""Automated Zero-Variance Financial Reconciliation Gate (PostgreSQL vs. dbt Gold).

Implements all 5 invariants from docs/architecture.md Section 7 using exact
`decimal.Decimal` arithmetic (zero floating-point math, zero epsilon tolerance):
  1. Transaction Count Parity
  2. Gross Amount Parity
  3. Fee Amount Parity
  4. Currency x Status Breakdown Parity (count, gross amount, fee amount)
  5. Double-Entry Ledger Balance (PostgreSQL == 0.0000, Gold == 0.0000, count parity)

Exits with code 0 on PASS, or code 1 on ANY non-zero variance.
"""

from __future__ import annotations

import json
import os
import sys
from decimal import Decimal, InvalidOperation
from typing import Any, Mapping

QUANT = Decimal("0.0001")
ZERO = Decimal("0.0000")


def to_decimal(value: Any, field_name: str = "value") -> Decimal:
    """Strictly convert non-float values to exact 4-decimal Decimal."""
    if isinstance(value, bool):
        raise TypeError(f"{field_name} must not be bool: {value!r}")
    if isinstance(value, float):
        raise TypeError(f"{field_name} must not be float (exact Decimal required): {value!r}")
    if isinstance(value, Decimal):
        if value.is_nan() or value.is_infinite():
            raise ValueError(f"{field_name} must be finite Decimal, got {value!r}")
        return value.quantize(QUANT)
    if isinstance(value, (int, str)):
        try:
            d = Decimal(str(value))
        except InvalidOperation as exc:
            raise ValueError(f"Invalid Decimal for {field_name}: {value!r}") from exc
        if d.is_nan() or d.is_infinite():
            raise ValueError(f"{field_name} must be finite Decimal, got {value!r}")
        return d.quantize(QUANT)
    raise TypeError(f"Unsupported type for {field_name}: {type(value).__name__}")


def _fmt(val: Decimal) -> str:
    return f"{val.quantize(QUANT):.4f}"


def _normalize_bucket(raw: Any, key: Any) -> tuple[int, Decimal, Decimal | None]:
    """Normalize a (currency, status) bucket from dict or tuple."""
    if isinstance(raw, Mapping):
        count = int(raw["count"])
        amount = to_decimal(raw["amount"], f"bucket[{key}].amount")
        fee = to_decimal(raw["fee_amount"], f"bucket[{key}].fee_amount") if "fee_amount" in raw else None
        return count, amount, fee
    if isinstance(raw, (tuple, list)):
        if len(raw) == 2:
            return int(raw[0]), to_decimal(raw[1], f"bucket[{key}].amount"), None
        if len(raw) == 3:
            return (
                int(raw[0]),
                to_decimal(raw[1], f"bucket[{key}].amount"),
                to_decimal(raw[2], f"bucket[{key}].fee_amount"),
            )
    raise ValueError(f"Unsupported bucket value for {key!r}: {raw!r}")


def _bucket_key_str(key: Any) -> str:
    if isinstance(key, tuple) and len(key) == 2:
        return f"{key[0]}|{key[1]}"
    return str(key)


def evaluate_reconciliation(
    *,
    pg_count: int,
    gold_count: int,
    pg_amount: Decimal,
    gold_amount: Decimal,
    pg_fee: Decimal,
    gold_fee: Decimal,
    pg_buckets: Mapping[Any, Any],
    gold_buckets: Mapping[Any, Any],
    pg_ledger_count: int,
    gold_ledger_count: int,
    pg_ledger_imbalance: Decimal,
    gold_ledger_imbalance: Decimal,
) -> dict[str, Any]:
    """Pure zero-variance evaluator returning a structured PASS/FAIL JSON-serializable report."""
    pg_count = int(pg_count)
    gold_count = int(gold_count)
    pg_ledger_count = int(pg_ledger_count)
    gold_ledger_count = int(gold_ledger_count)

    pg_amt = to_decimal(pg_amount, "pg_amount")
    gold_amt = to_decimal(gold_amount, "gold_amount")
    pg_fee_d = to_decimal(pg_fee, "pg_fee")
    gold_fee_d = to_decimal(gold_fee, "gold_fee")
    pg_ledger_imb = to_decimal(pg_ledger_imbalance, "pg_ledger_imbalance")
    gold_ledger_imb = to_decimal(gold_ledger_imbalance, "gold_ledger_imbalance")

    count_diff = pg_count - gold_count
    amount_diff = (pg_amt - gold_amt).quantize(QUANT)
    fee_diff = (pg_fee_d - gold_fee_d).quantize(QUANT)
    ledger_count_diff = pg_ledger_count - gold_ledger_count

    # Check 4: Currency x Status breakdown parity
    all_keys = sorted(set(pg_buckets.keys()) | set(gold_buckets.keys()), key=_bucket_key_str)
    bucket_discrepancies: list[dict[str, Any]] = []
    bucket_summary: dict[str, dict[str, Any]] = {}
    for key in all_keys:
        k_str = _bucket_key_str(key)
        pg_b = _normalize_bucket(pg_buckets[key], key) if key in pg_buckets else (0, ZERO, ZERO)
        gold_b = _normalize_bucket(gold_buckets[key], key) if key in gold_buckets else (0, ZERO, ZERO)

        b_cnt_diff = pg_b[0] - gold_b[0]
        b_amt_diff = (pg_b[1] - gold_b[1]).quantize(QUANT)
        check_fee = pg_b[2] is not None or gold_b[2] is not None
        pg_b_fee = pg_b[2] if pg_b[2] is not None else ZERO
        gold_b_fee = gold_b[2] if gold_b[2] is not None else ZERO
        b_fee_diff = (pg_b_fee - gold_b_fee).quantize(QUANT) if check_fee else ZERO

        bucket_ok = (b_cnt_diff == 0) and (b_amt_diff == ZERO) and (b_fee_diff == ZERO)
        entry: dict[str, Any] = {
            "pg_count": pg_b[0],
            "gold_count": gold_b[0],
            "count_diff": b_cnt_diff,
            "pg_amount": _fmt(pg_b[1]),
            "gold_amount": _fmt(gold_b[1]),
            "amount_diff": _fmt(b_amt_diff),
            "status": "PASS" if bucket_ok else "FAIL",
        }
        if check_fee:
            entry["pg_fee_amount"] = _fmt(pg_b_fee)
            entry["gold_fee_amount"] = _fmt(gold_b_fee)
            entry["fee_diff"] = _fmt(b_fee_diff)
        bucket_summary[k_str] = entry
        if not bucket_ok:
            bucket_discrepancies.append({"bucket": k_str, **entry})

    checks = {
        "transaction_count_parity": {
            "pg": pg_count,
            "gold": gold_count,
            "diff": count_diff,
            "status": "PASS" if count_diff == 0 else "FAIL",
        },
        "gross_amount_parity": {
            "pg": _fmt(pg_amt),
            "gold": _fmt(gold_amt),
            "diff": _fmt(amount_diff),
            "status": "PASS" if amount_diff == ZERO else "FAIL",
        },
        "fee_amount_parity": {
            "pg": _fmt(pg_fee_d),
            "gold": _fmt(gold_fee_d),
            "diff": _fmt(fee_diff),
            "status": "PASS" if fee_diff == ZERO else "FAIL",
        },
        "currency_status_breakdown": {
            "bucket_count": len(all_keys),
            "discrepancies": bucket_discrepancies,
            "buckets": bucket_summary,
            "status": "PASS" if not bucket_discrepancies else "FAIL",
        },
        "double_entry_ledger_balance": {
            "pg_ledger_count": pg_ledger_count,
            "gold_ledger_count": gold_ledger_count,
            "ledger_count_diff": ledger_count_diff,
            "pg_ledger_imbalance": _fmt(pg_ledger_imb),
            "gold_ledger_imbalance": _fmt(gold_ledger_imb),
            "status": (
                "PASS"
                if ledger_count_diff == 0 and pg_ledger_imb == ZERO and gold_ledger_imb == ZERO
                else "FAIL"
            ),
        },
    }

    overall_pass = all(c["status"] == "PASS" for c in checks.values())
    return {
        "status": "PASS" if overall_pass else "FAIL",
        "tolerance": "0.0000",
        "checks": checks,
    }


def _fetch_postgres_metrics() -> dict[str, Any]:
    import psycopg2

    conn = psycopg2.connect(
        host=os.getenv("PG_HOST", "postgres"),
        port=int(os.getenv("PG_PORT", "5432")),
        user=os.getenv("PG_USER", "fintech"),
        password=os.getenv("PG_PASSWORD", "fintech_secret"),
        dbname=os.getenv("PG_DB", "fintech_oltp"),
    )
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(SUM(amount), 0)::NUMERIC(18, 4),
                    COALESCE(SUM(fee_amount), 0)::NUMERIC(18, 4)
                FROM public.transactions;
                """
            )
            pg_count, pg_amount, pg_fee = cur.fetchone()

            cur.execute(
                """
                SELECT
                    currency,
                    status,
                    COUNT(*),
                    COALESCE(SUM(amount), 0)::NUMERIC(18, 4),
                    COALESCE(SUM(fee_amount), 0)::NUMERIC(18, 4)
                FROM public.transactions
                GROUP BY currency, status
                ORDER BY currency, status;
                """
            )
            pg_buckets = {
                (str(cur_code).strip(), str(status).strip()): {
                    "count": int(cnt),
                    "amount": to_decimal(amt, "pg.bucket.amount"),
                    "fee_amount": to_decimal(fee, "pg.bucket.fee_amount"),
                }
                for cur_code, status, cnt, amt, fee in cur.fetchall()
            }

            cur.execute(
                """
                SELECT
                    COUNT(*),
                    COALESCE(
                        SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END),
                        0
                    )::NUMERIC(18, 4)
                FROM public.ledger_entries;
                """
            )
            pg_ledger_count, pg_ledger_imbalance = cur.fetchone()
    finally:
        conn.close()

    return {
        "pg_count": int(pg_count),
        "pg_amount": to_decimal(pg_amount, "pg.amount"),
        "pg_fee": to_decimal(pg_fee, "pg.fee"),
        "pg_buckets": pg_buckets,
        "pg_ledger_count": int(pg_ledger_count),
        "pg_ledger_imbalance": to_decimal(pg_ledger_imbalance, "pg.ledger_imbalance"),
    }


def _fetch_gold_metrics(duckdb_path: str) -> dict[str, Any]:
    import duckdb

    con = duckdb.connect(duckdb_path, read_only=True)
    try:
        gold_count, gold_amount, gold_fee = con.execute(
            """
            SELECT
                COUNT(*),
                CAST(COALESCE(SUM(amount), 0) AS DECIMAL(18, 4)),
                CAST(COALESCE(SUM(fee_amount), 0) AS DECIMAL(18, 4))
            FROM gold.fct_transactions;
            """
        ).fetchone()

        bucket_rows = con.execute(
            """
            SELECT
                currency,
                status,
                COUNT(*),
                CAST(COALESCE(SUM(amount), 0) AS DECIMAL(18, 4)),
                CAST(COALESCE(SUM(fee_amount), 0) AS DECIMAL(18, 4))
            FROM gold.fct_transactions
            GROUP BY currency, status
            ORDER BY currency, status;
            """
        ).fetchall()
        gold_buckets = {
            (str(cur_code).strip(), str(status).strip()): {
                "count": int(cnt),
                "amount": to_decimal(amt, "gold.bucket.amount"),
                "fee_amount": to_decimal(fee, "gold.bucket.fee_amount"),
            }
            for cur_code, status, cnt, amt, fee in bucket_rows
        }

        gold_ledger_count, gold_ledger_imbalance = con.execute(
            """
            SELECT
                COALESCE(SUM(entry_count), 0),
                CAST(COALESCE(SUM(net_ledger_delta), 0) AS DECIMAL(18, 4))
            FROM gold.fct_ledger_summary;
            """
        ).fetchone()
    finally:
        con.close()

    return {
        "gold_count": int(gold_count),
        "gold_amount": to_decimal(gold_amount, "gold.amount"),
        "gold_fee": to_decimal(gold_fee, "gold.fee"),
        "gold_buckets": gold_buckets,
        "gold_ledger_count": int(gold_ledger_count),
        "gold_ledger_imbalance": to_decimal(gold_ledger_imbalance, "gold.ledger_imbalance"),
    }


def run_reconciliation(duckdb_path: str | None = None) -> dict[str, Any]:
    """Execute live PostgreSQL vs. DuckDB Gold reconciliation and return the report."""
    db_path = duckdb_path or os.getenv("DUCKDB_PATH", "/app/data/fintech_gold.duckdb")
    pg_metrics = _fetch_postgres_metrics()
    gold_metrics = _fetch_gold_metrics(db_path)
    return evaluate_reconciliation(**pg_metrics, **gold_metrics)


def main() -> int:
    report = run_reconciliation()
    print(json.dumps(report, indent=2, sort_keys=True))
    return 0 if report["status"] == "PASS" else 1


if __name__ == "__main__":
    sys.exit(main())
