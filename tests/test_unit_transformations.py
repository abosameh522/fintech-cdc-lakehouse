"""Fast offline unit tests (zero Docker, zero external services, zero floats for money).

Exercises the exact shared production modules:
  - producer.models & producer.chaos_producer
  - streaming.config, streaming.iceberg_ddl, streaming.transformations
  - analytics.resolve_iceberg_views
  - analytics.reconcile
"""

from __future__ import annotations

import hashlib
import json
import random
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any

import pytest

from analytics.reconcile import evaluate_reconciliation, to_decimal
from analytics.resolve_iceberg_views import (
    DEFAULT_TABLE_MAPPINGS,
    ResolverConfig,
    build_s3_secret_sql,
    build_view_sql,
    fetch_metadata_location,
    parse_s3_endpoint,
)
from producer.chaos_producer import (
    build_debezium_transaction_envelope,
    build_ledger_pair,
    build_malformed_payload,
    build_transaction,
    generate_accounts,
)
from producer.models import (
    Merchant,
    format_money,
    to_money,
)
from streaming.config import StreamingConfig, build_spark_conf_map
from streaming.iceberg_ddl import build_ddl_statements
from streaming.transformations import (
    ALERT_AMOUNT_SPIKE,
    ALERT_HIGH_VELOCITY,
    ALERT_HIGH_VELOCITY_AND_SPIKE,
    ERR_INVALID_AMOUNT,
    ERR_INVALID_DECIMAL,
    ERR_INVALID_TIMESTAMP,
    ERR_MALFORMED_JSON,
    ERR_MISSING_REQUIRED_FIELD,
    REQUIRED_TXN_FIELDS,
    SEVERITY_CRITICAL,
    SEVERITY_HIGH,
    SEVERITY_MEDIUM,
    classify_fraud_alert,
    compute_alert_id,
    compute_deterministic_id,
    parse_decimal_exact,
    parse_iso_timestamp,
    validate_transaction_payload,
)

NOW_UTC = datetime(2026, 12, 26, 14, 0, 0, 123456, tzinfo=timezone.utc)


def _sample_valid_envelope(**after_overrides: Any) -> dict[str, Any]:
    after: dict[str, Any] = {
        "transaction_id": "11111111-1111-4111-8111-111111111111",
        "account_id": "22222222-2222-4222-8222-222222222222",
        "merchant_id": "33333333-3333-4333-8333-333333333333",
        "transaction_type": "PURCHASE",
        "status": "COMPLETED",
        "amount": "123.4567",
        "fee_amount": "1.8519",
        "currency": "USD",
        "event_time": "2026-12-26T14:00:00.123456Z",
        "created_at": "2026-12-26T14:00:01.000000Z",
        "updated_at": "2026-12-26T14:00:01.000000Z",
    }
    after.update(after_overrides)
    return {
        "before": None,
        "after": after,
        "source": {"connector": "postgresql", "table": "transactions"},
        "op": "c",
        "ts_ms": 1798293601000,
    }


def _perfect_reconcile_kwargs() -> dict[str, Any]:
    return {
        "pg_count": 51,
        "gold_count": 51,
        "pg_amount": Decimal("24726.5300"),
        "gold_amount": Decimal("24726.5300"),
        "pg_fee": Decimal("247.6875"),
        "gold_fee": Decimal("247.6875"),
        "pg_buckets": {
            ("USD", "COMPLETED"): {
                "count": 30,
                "amount": Decimal("15000.0000"),
                "fee_amount": Decimal("150.0000"),
            },
            ("EUR", "PENDING"): {
                "count": 21,
                "amount": Decimal("9726.5300"),
                "fee_amount": Decimal("97.6875"),
            },
        },
        "gold_buckets": {
            ("USD", "COMPLETED"): {
                "count": 30,
                "amount": Decimal("15000.0000"),
                "fee_amount": Decimal("150.0000"),
            },
            ("EUR", "PENDING"): {
                "count": 21,
                "amount": Decimal("9726.5300"),
                "fee_amount": Decimal("97.6875"),
            },
        },
        "pg_ledger_count": 88,
        "gold_ledger_count": 88,
        "pg_ledger_imbalance": Decimal("0.0000"),
        "gold_ledger_imbalance": Decimal("0.0000"),
    }


# -----------------------------------------------------------------------------
# Exact Decimal(18, 4) precision & producer invariants
# -----------------------------------------------------------------------------


class TestExactDecimalAndProducer:
    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("0", Decimal("0.0000")),
            ("10.1", Decimal("10.1000")),
            ("123.45674", Decimal("123.4567")),
            ("123.45675", Decimal("123.4568")),
            (42, Decimal("42.0000")),
            (Decimal("99999999999999.9999"), Decimal("99999999999999.9999")),
        ],
    )
    def test_to_money_exact_quantization(self, raw: Any, expected: Decimal) -> None:
        assert to_money(raw) == expected
        assert format_money(raw) == f"{expected:.4f}"

    @pytest.mark.parametrize("bad", [0.1, 12.34, True, False])
    def test_to_money_rejects_float_and_bool(self, bad: Any) -> None:
        with pytest.raises(TypeError):
            to_money(bad)

    @pytest.mark.parametrize("bad", ["NaN", "Infinity", "-Infinity", "abc", ""])
    def test_to_money_rejects_non_finite_and_invalid(self, bad: str) -> None:
        with pytest.raises(ValueError):
            to_money(bad)

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            ("0.0000", Decimal("0.0000")),
            ("42", Decimal("42.0000")),
            ("12.34", Decimal("12.3400")),
            ("  98765.4321  ", Decimal("98765.4321")),
            ("-99.5000", Decimal("-99.5000")),
            ("99999999999999.9999", Decimal("99999999999999.9999")),
        ],
    )
    def test_parse_decimal_exact_valid(self, raw: str, expected: Decimal) -> None:
        result = parse_decimal_exact(raw)
        assert result == expected
        assert isinstance(result, Decimal)

    @pytest.mark.parametrize(
        "bad",
        [
            None,
            12.34,
            True,
            False,
            100,
            "",
            "   ",
            "NOT_A_DECIMAL",
            "12.34567",  # > 4 fractional digits forbidden (no silent rounding)
            "1e5",  # scientific notation forbidden
            "100000000000000.0000",  # 15 integer digits overflows DECIMAL(18,4)
            "NaN",
            "Infinity",
        ],
    )
    def test_parse_decimal_exact_invalid(self, bad: Any) -> None:
        assert parse_decimal_exact(bad) is None

    def test_double_entry_ledger_pair_and_envelope_strings(self) -> None:
        rng = random.Random(42)
        accounts = generate_accounts(2, rng, NOW_UTC)
        merchant = Merchant(
            merchant_id="33333333-3333-4333-8333-333333333333",
            merchant_name="Acme FinTech Test",
            mcc_code="5411",
            country_code="US",
            risk_tier="LOW",
            created_at=NOW_UTC,
            updated_at=NOW_UTC,
        )
        txn = build_transaction(
            account=accounts[0],
            merchant=merchant,
            event_time=NOW_UTC,
            now=NOW_UTC,
            rng=rng,
            amount=Decimal("250.1234"),
            status="COMPLETED",
            txn_type="PURCHASE",
        )
        debit, credit = build_ledger_pair(txn, accounts[1].account_id, rng)
        assert debit.entry_type == "DEBIT"
        assert credit.entry_type == "CREDIT"
        assert debit.amount == credit.amount == Decimal("250.1234")
        assert debit.amount - credit.amount == Decimal("0.0000")

        env = build_debezium_transaction_envelope(txn, op="c")
        assert isinstance(env["after"]["amount"], str)
        assert isinstance(env["after"]["fee_amount"], str)
        assert env["after"]["amount"] == "250.1234"
        assert env["after"]["fee_amount"] == "3.7519"


# -----------------------------------------------------------------------------
# DLQ validation & poison-pill classification
# -----------------------------------------------------------------------------


class TestDLQValidation:
    def test_valid_payload_parses_exact_decimals(self) -> None:
        raw = json.dumps(_sample_valid_envelope())
        res = validate_transaction_payload(raw)
        assert res["error_code"] is None
        assert res["amount"] == Decimal("123.4567")
        assert res["fee_amount"] == Decimal("1.8519")
        assert res["cdc_op"] == "c"
        assert res["event_time"] == NOW_UTC

    def test_zero_fee_is_allowed_and_missing_audit_timestamps_default(self) -> None:
        env = _sample_valid_envelope(fee_amount="0.0000")
        env["after"].pop("created_at")
        env["after"].pop("updated_at")
        res = validate_transaction_payload(json.dumps(env))
        assert res["error_code"] is None
        assert res["fee_amount"] == Decimal("0.0000")
        assert res["created_at"] == res["event_time"]
        assert res["updated_at"] == res["event_time"]

    @pytest.mark.parametrize("raw", [None, "", "   ", "{broken", "[1, 2, 3]", '"hello"'])
    def test_malformed_json_classified(self, raw: str | None) -> None:
        res = validate_transaction_payload(raw)
        assert res["error_code"] == ERR_MALFORMED_JSON

    @pytest.mark.parametrize("field_name", REQUIRED_TXN_FIELDS)
    def test_missing_each_required_field_classified(self, field_name: str) -> None:
        env = _sample_valid_envelope()
        env["after"][field_name] = ""
        res = validate_transaction_payload(json.dumps(env))
        assert res["error_code"] == ERR_MISSING_REQUIRED_FIELD
        assert field_name in res["error_message"]

    def test_missing_after_object_classified(self) -> None:
        res = validate_transaction_payload(json.dumps({"op": "c", "after": None}))
        assert res["error_code"] == ERR_MISSING_REQUIRED_FIELD

    @pytest.mark.parametrize(
        "overrides",
        [
            {"amount": "NOT_A_DECIMAL"},
            {"amount": "10.12345"},
            {"amount": "1e3"},
            {"fee_amount": "BAD"},
        ],
    )
    def test_invalid_decimal_classified(self, overrides: dict[str, Any]) -> None:
        res = validate_transaction_payload(json.dumps(_sample_valid_envelope(**overrides)))
        assert res["error_code"] == ERR_INVALID_DECIMAL

    @pytest.mark.parametrize(
        "overrides",
        [
            {"amount": "0.0000"},
            {"amount": "-0.0001"},
            {"fee_amount": "-1.0000"},
        ],
    )
    def test_invalid_amount_classified(self, overrides: dict[str, Any]) -> None:
        res = validate_transaction_payload(json.dumps(_sample_valid_envelope(**overrides)))
        assert res["error_code"] == ERR_INVALID_AMOUNT

    @pytest.mark.parametrize(
        "overrides",
        [
            {"event_time": "not-a-timestamp"},
            {"created_at": "2026-99-99T00:00:00Z"},
            {"updated_at": "invalid"},
        ],
    )
    def test_invalid_timestamp_classified(self, overrides: dict[str, Any]) -> None:
        res = validate_transaction_payload(json.dumps(_sample_valid_envelope(**overrides)))
        assert res["error_code"] == ERR_INVALID_TIMESTAMP

    def test_all_five_producer_poison_pill_archetypes(self) -> None:
        expected_codes = [
            ERR_MALFORMED_JSON,
            ERR_MISSING_REQUIRED_FIELD,
            ERR_INVALID_DECIMAL,
            ERR_INVALID_AMOUNT,
            ERR_INVALID_TIMESTAMP,
        ]
        for idx, expected_code in enumerate(expected_codes):
            _, value_bytes = build_malformed_payload(idx, NOW_UTC)
            res = validate_transaction_payload(value_bytes.decode("utf-8"))
            assert res["error_code"] == expected_code, (idx, expected_code, res)

    def test_parse_iso_timestamp_handles_z_and_rejects_garbage(self) -> None:
        assert parse_iso_timestamp("2026-12-26T14:00:00Z") == datetime(
            2026, 12, 26, 14, 0, 0, tzinfo=timezone.utc
        )
        assert parse_iso_timestamp("not-a-date") is None
        assert parse_iso_timestamp(None) is None


# -----------------------------------------------------------------------------
# Fraud rules & deterministic SHA-256 IDs
# -----------------------------------------------------------------------------


class TestFraudAndDeterministicIds:
    @pytest.mark.parametrize(
        ("txn_count", "window_total", "max_single", "expected"),
        [
            (4, Decimal("4999.9999"), Decimal("2999.9999"), (None, None)),
            (5, Decimal("500.0000"), Decimal("100.0000"), (ALERT_HIGH_VELOCITY, SEVERITY_MEDIUM)),
            (1, Decimal("3000.0000"), Decimal("3000.0000"), (ALERT_AMOUNT_SPIKE, SEVERITY_HIGH)),
            (4, Decimal("5000.0000"), Decimal("1500.0000"), (ALERT_AMOUNT_SPIKE, SEVERITY_HIGH)),
            (5, Decimal("5000.0000"), Decimal("1000.0000"), (ALERT_HIGH_VELOCITY_AND_SPIKE, SEVERITY_CRITICAL)),
            (6, Decimal("5200.0000"), Decimal("3500.0000"), (ALERT_HIGH_VELOCITY_AND_SPIKE, SEVERITY_CRITICAL)),
        ],
    )
    def test_classify_fraud_alert_thresholds(
        self,
        txn_count: int,
        window_total: Decimal,
        max_single: Decimal,
        expected: tuple[str | None, str | None],
    ) -> None:
        assert classify_fraud_alert(txn_count, window_total, max_single) == expected

    def test_deterministic_ids_match_sha256(self) -> None:
        raw_id = compute_deterministic_id("fintech.public.transactions", 0, 42)
        assert raw_id == hashlib.sha256(b"fintech.public.transactions|0|42").hexdigest()
        assert raw_id == compute_deterministic_id("fintech.public.transactions", 0, 42)
        assert raw_id != compute_deterministic_id("fintech.public.transactions", 0, 43)

        alert_id = compute_alert_id("acct-1", "2026-12-26 14:00:00", "2026-12-26 14:05:00")
        assert alert_id == hashlib.sha256(
            b"acct-1|2026-12-26 14:00:00|2026-12-26 14:05:00"
        ).hexdigest()
        assert len(alert_id) == 64


# -----------------------------------------------------------------------------
# Zero-variance Financial Reconciliation evaluator
# -----------------------------------------------------------------------------


class TestReconciliationEvaluator:
    def test_exact_parity_passes_with_zero_tolerance(self) -> None:
        report = evaluate_reconciliation(**_perfect_reconcile_kwargs())
        assert report["status"] == "PASS"
        assert report["tolerance"] == "0.0000"
        assert report["checks"]["gross_amount_parity"]["diff"] == "0.0000"
        assert report["checks"]["fee_amount_parity"]["diff"] == "0.0000"
        assert report["checks"]["double_entry_ledger_balance"]["pg_ledger_imbalance"] == "0.0000"

    def test_fails_on_0_0001_amount_variance(self) -> None:
        kwargs = _perfect_reconcile_kwargs()
        kwargs["pg_amount"] = Decimal("24726.5301")
        report = evaluate_reconciliation(**kwargs)
        assert report["status"] == "FAIL"
        assert report["checks"]["gross_amount_parity"]["status"] == "FAIL"
        assert report["checks"]["gross_amount_parity"]["diff"] == "0.0001"

    def test_fails_on_0_0001_fee_variance(self) -> None:
        kwargs = _perfect_reconcile_kwargs()
        kwargs["gold_fee"] = Decimal("247.6874")
        report = evaluate_reconciliation(**kwargs)
        assert report["status"] == "FAIL"
        assert report["checks"]["fee_amount_parity"]["status"] == "FAIL"

    def test_fails_on_count_mismatch(self) -> None:
        kwargs = _perfect_reconcile_kwargs()
        kwargs["gold_count"] = 50
        report = evaluate_reconciliation(**kwargs)
        assert report["status"] == "FAIL"
        assert report["checks"]["transaction_count_parity"]["diff"] == 1

    def test_fails_on_bucket_discrepancy(self) -> None:
        kwargs = _perfect_reconcile_kwargs()
        kwargs["gold_buckets"] = {
            **kwargs["gold_buckets"],
            ("EUR", "PENDING"): {
                "count": 21,
                "amount": Decimal("9726.5299"),
                "fee_amount": Decimal("97.6875"),
            },
        }
        report = evaluate_reconciliation(**kwargs)
        assert report["status"] == "FAIL"
        assert report["checks"]["currency_status_breakdown"]["status"] == "FAIL"
        assert len(report["checks"]["currency_status_breakdown"]["discrepancies"]) == 1

    def test_fails_on_ledger_imbalance_or_count_diff(self) -> None:
        kwargs = _perfect_reconcile_kwargs()
        kwargs["gold_ledger_imbalance"] = Decimal("0.0001")
        assert evaluate_reconciliation(**kwargs)["status"] == "FAIL"

        kwargs = _perfect_reconcile_kwargs()
        kwargs["gold_ledger_count"] = 86
        assert evaluate_reconciliation(**kwargs)["status"] == "FAIL"

    @pytest.mark.parametrize("bad", [0.1, True, False])
    def test_reconcile_to_decimal_rejects_float_and_bool(self, bad: Any) -> None:
        with pytest.raises(TypeError):
            to_decimal(bad)

    @pytest.mark.parametrize("bad", ["NaN", "Infinity", "oops"])
    def test_reconcile_to_decimal_rejects_non_finite(self, bad: str) -> None:
        with pytest.raises(ValueError):
            to_decimal(bad)


# -----------------------------------------------------------------------------
# Iceberg REST resolver & Spark DDL / Config invariants
# -----------------------------------------------------------------------------


class TestResolverAndStreamingConfig:
    def test_parse_s3_endpoint_normalization(self) -> None:
        assert parse_s3_endpoint("minio:9000") == ("minio:9000", False)
        assert parse_s3_endpoint("http://minio:9000/") == ("minio:9000", False)
        assert parse_s3_endpoint("https://s3.example.com:9443") == ("s3.example.com:9443", True)
        with pytest.raises(ValueError):
            parse_s3_endpoint("   ")

    def test_resolver_sql_omits_allow_moved_paths_and_escapes_quotes(self) -> None:
        cfg = ResolverConfig(
            iceberg_rest_uri="http://iceberg-rest:8181",
            minio_endpoint="minio:9000",
            minio_use_ssl=False,
            minio_access_key="ad'min",
            minio_secret_key="pass'word",
            aws_region="us-east-1",
            duckdb_path="/app/data/fintech_gold.duckdb",
        )
        secret_sql = build_s3_secret_sql(cfg)
        assert "TYPE S3" in secret_sql
        assert "URL_STYLE 'path'" in secret_sql
        assert "ad''min" in secret_sql
        assert "pass''word" in secret_sql

        view_sql = build_view_sql(
            "iceberg_src",
            "silver_transactions",
            "s3://warehouse/silver/transactions/metadata/00001-abc.metadata.json",
        )
        assert "CREATE OR REPLACE VIEW iceberg_src.silver_transactions AS" in view_sql
        assert "allow_moved_paths" not in view_sql
        assert len(DEFAULT_TABLE_MAPPINGS) == 6

        with pytest.raises(ValueError):
            build_view_sql("iceberg_src", "bad", "http://not-s3/meta.json")

    def test_fetch_metadata_location_parses_catalog_response(self) -> None:
        class _FakeResp:
            status_code = 200
            text = ""

            def json(self) -> dict[str, str]:
                return {
                    "metadata-location": "s3://warehouse/silver/transactions/metadata/00002-xyz.metadata.json"
                }

        class _FakeSession:
            def get(self, url: str, timeout: int) -> _FakeResp:
                assert url == "http://iceberg-rest:8181/v1/namespaces/silver/tables/transactions"
                return _FakeResp()

        cfg = ResolverConfig(
            iceberg_rest_uri="http://iceberg-rest:8181",
            minio_endpoint="minio:9000",
            minio_use_ssl=False,
            minio_access_key="admin",
            minio_secret_key="password123",
            aws_region="us-east-1",
            duckdb_path="/app/data/fintech_gold.duckdb",
            http_retries=1,
        )
        loc = fetch_metadata_location(cfg, "silver", "transactions", session=_FakeSession())
        assert loc.endswith("00002-xyz.metadata.json")

    def test_iceberg_ddl_and_spark_conf_enforce_exact_decimals(self) -> None:
        cfg = StreamingConfig()
        ddls = build_ddl_statements(cfg)
        assert len(ddls) == 9  # 2 namespaces + 7 tables
        for stmt in ddls:
            upper = stmt.upper()
            assert " FLOAT" not in upper
            assert " DOUBLE" not in upper
            assert " REAL" not in upper

        conf = build_spark_conf_map(cfg, enable_ui=False)
        assert conf["spark.sql.catalog.lakehouse.type"] == "rest"
        assert conf["spark.sql.catalog.lakehouse.uri"] == "http://iceberg-rest:8181"
        assert conf["spark.sql.catalog.lakehouse.s3.path-style-access"] == "true"
        assert conf["spark.sql.iceberg.check-nullability"] == "false"
