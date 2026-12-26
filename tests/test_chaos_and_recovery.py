"""Live Chaos Engineering & Crash/Recovery Pytest Suite (ZERO mocking).

Executes a real mid-stream `docker kill -s SIGKILL fintech-spark-streaming`
against the live Docker Compose stack while injecting:
  1. Pre-crash batch (new dedicated account + valid/late/fraud-burst txns + dupes + 5 poison pills)
  2. In-flight wave immediately preceding SIGKILL
  3. During-downtime batch while Spark is confirmed DEAD (ExitCode=137), including:
     - a second dedicated fraud-burst account
     - duplicate webhooks for downtime transactions
     - explicit replay of ALREADY-COMMITTED pre-crash transaction envelopes (cross-restart dedup!)
     - 5 additional poison pills covering all 5 DLQ error codes
  4. Real recovery via `docker compose up -d spark-streaming` WITHOUT wiping checkpoints

Asserts:
  - Checkpoints were preserved and offsets strictly advanced across the crash
  - Zero Data Loss: exact set equality of every transaction_id across Postgres, Silver, and Gold
  - Zero Double-Counting: COUNT(*) == COUNT(DISTINCT id) across Raw, DLQ, Silver, and Gold
  - DLQ Integrity: exact delta == 10 new poison pills (+2 of each of the 5 error codes)
  - Real-Time Fraud Detection: CRITICAL HIGH_VELOCITY_AND_SPIKE alerts for BOTH burst accounts
  - Exact DECIMAL(18, 4) parity and exit code 0 / 0.0000 variance from analytics/reconcile.py
"""

from __future__ import annotations

import json
import random
import time
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from producer.chaos_producer import (
    FRAUD_BURST_TXN_COUNT,
    _fetch_existing_accounts,
    _fetch_existing_merchants,
    _insert_accounts,
    _insert_txn_and_ledger,
    _random_money,
    build_debezium_transaction_envelope,
    build_malformed_payload,
    build_transaction,
    generate_accounts,
)
from producer.models import Transaction, to_money
from tests.conftest import (
    CONTAINER_NAMES,
    fetch_pg_snapshot,
    get_container_state,
    get_kafka_topic_total_offsets,
    kill_container_sigkill,
    list_spark_checkpoint_offsets,
    query_gold_duckdb,
    query_iceberg_table_via_duckdb,
    refresh_gold_layer,
    restart_spark_streaming,
    run_reconciliation_gate,
    wait_for_pipeline_parity,
    wait_until,
)

EXPECTED_DLQ_CODES = (
    "MALFORMED_JSON",
    "MISSING_REQUIRED_FIELD",
    "INVALID_DECIMAL",
    "INVALID_AMOUNT",
    "INVALID_TIMESTAMP",
)


def _inject_chaos_wave(
    pg_conn: Any,
    kafka_producer: Any,
    txn_topic: str,
    *,
    seed: int,
    valid_count: int,
    late_count: int,
    include_fraud_burst: bool,
    duplicates_count: int,
    malformed_count: int,
) -> dict[str, Any]:
    """Commit real ACID txns/ledger pairs to Postgres and real dupes/poison pills to Kafka."""
    rng = random.Random(seed)
    now = datetime.now(timezone.utc)
    committed_txns: list[Transaction] = []
    burst_account_id: str | None = None
    ledger_created = 0

    with pg_conn.cursor() as cur:
        all_merchants = _fetch_existing_merchants(cur)
        assert all_merchants, "Expected seeded merchants in PostgreSQL before chaos wave"

        if include_fraud_burst:
            new_acct = generate_accounts(1, rng, now)[0]
            _insert_accounts(cur, [new_acct])
            burst_account_id = new_acct.account_id

        all_accounts = _fetch_existing_accounts(cur)
        assert all_accounts, "Expected seeded accounts in PostgreSQL before chaos wave"

        # 1. Valid current transactions
        for _ in range(valid_count):
            acct = rng.choice(all_accounts)
            merch = rng.choice(all_merchants)
            event_time = now - timedelta(seconds=rng.randint(1, 50))
            txn = build_transaction(
                account=acct,
                merchant=merch,
                event_time=event_time,
                now=now,
                rng=rng,
            )
            ledger_created += _insert_txn_and_ledger(cur, txn, all_accounts, rng)
            committed_txns.append(txn)

        # 2. Late-arriving valid transactions (2-4 min backdated, within 10m watermark)
        for _ in range(late_count):
            acct = rng.choice(all_accounts)
            merch = rng.choice(all_merchants)
            event_time = now - timedelta(seconds=rng.randint(120, 240))
            txn = build_transaction(
                account=acct,
                merchant=merch,
                event_time=event_time,
                now=now,
                rng=rng,
                status="COMPLETED",
            )
            ledger_created += _insert_txn_and_ledger(cur, txn, all_accounts, rng)
            committed_txns.append(txn)

        # 3. Dedicated fraud velocity burst (6 txns within 25s + single spike >= $3500)
        if include_fraud_burst and burst_account_id is not None:
            target_acct = next(a for a in all_accounts if a.account_id == burst_account_id)
            burst_start = now - timedelta(seconds=45)
            for i in range(FRAUD_BURST_TXN_COUNT):
                merch = rng.choice(all_merchants)
                event_time = burst_start + timedelta(seconds=i * 4)
                if i == FRAUD_BURST_TXN_COUNT - 1:
                    amt = _random_money(rng, 360_000, 495_000)
                else:
                    amt = _random_money(rng, 25_000, 60_000)
                txn = build_transaction(
                    account=target_acct,
                    merchant=merch,
                    event_time=event_time,
                    now=now,
                    rng=rng,
                    amount=amt,
                    status="COMPLETED",
                    txn_type="PURCHASE",
                )
                ledger_created += _insert_txn_and_ledger(cur, txn, all_accounts, rng)
                committed_txns.append(txn)

    # 4. Duplicate Debezium envelopes directly to Kafka
    duplicates_sent = 0
    for dup_idx in range(duplicates_count):
        target_txn = committed_txns[dup_idx % len(committed_txns)]
        env = build_debezium_transaction_envelope(target_txn, op="c")
        key_bytes = json.dumps({"transaction_id": target_txn.transaction_id}).encode("utf-8")
        val_bytes = json.dumps(env).encode("utf-8")
        kafka_producer.send(txn_topic, key=key_bytes, value=val_bytes)
        duplicates_sent += 1

    # 5. Malformed poison pills directly to Kafka (hits all 5 archetypes when count >= 5)
    malformed_sent = 0
    for bad_idx in range(malformed_count):
        key_bytes, val_bytes = build_malformed_payload(bad_idx, now)
        kafka_producer.send(txn_topic, key=key_bytes, value=val_bytes)
        malformed_sent += 1

    if duplicates_sent or malformed_sent:
        kafka_producer.flush(timeout=30)

    return {
        "seed": seed,
        "burst_account_id": burst_account_id,
        "pg_txns_added": len(committed_txns),
        "pg_txn_ids": [t.transaction_id for t in committed_txns],
        "ledger_entries_added": ledger_created,
        "duplicates_sent": duplicates_sent,
        "malformed_sent": malformed_sent,
        "committed_txns": committed_txns,
    }


def _replay_existing_txns_as_duplicates(
    pg_conn: Any,
    kafka_producer: Any,
    txn_topic: str,
    txn_ids: list[str],
) -> int:
    """Re-read committed rows from Postgres and replay exact Debezium duplicates to Kafka."""
    with pg_conn.cursor() as cur:
        cur.execute(
            """
            SELECT transaction_id, account_id, merchant_id, transaction_type,
                   status, amount, fee_amount, currency, event_time, created_at, updated_at
            FROM public.transactions
            WHERE transaction_id = ANY(%s::uuid[])
            """,
            (txn_ids,),
        )
        rows = cur.fetchall()

    assert len(rows) == len(txn_ids), f"Expected {len(txn_ids)} rows for replay, found {len(rows)}"
    for r in rows:
        txn = Transaction(
            transaction_id=str(r[0]),
            account_id=str(r[1]),
            merchant_id=str(r[2]),
            transaction_type=str(r[3]),
            status=str(r[4]),
            amount=to_money(r[5]),
            fee_amount=to_money(r[6]),
            currency=str(r[7]).strip(),
            event_time=r[8],
            created_at=r[9],
            updated_at=r[10],
        )
        env = build_debezium_transaction_envelope(txn, op="c")
        key_bytes = json.dumps({"transaction_id": txn.transaction_id}).encode("utf-8")
        val_bytes = json.dumps(env).encode("utf-8")
        kafka_producer.send(txn_topic, key=key_bytes, value=val_bytes)

    kafka_producer.flush(timeout=30)
    return len(rows)


def _fetch_dlq_summary() -> tuple[int, int, dict[str, int]]:
    stats = query_iceberg_table_via_duckdb(
        "bronze",
        "transactions_dlq",
        "SELECT COUNT(*) AS cnt, COUNT(DISTINCT dlq_id) AS distinct_cnt FROM {tbl}",
    )[0]
    by_code_rows = query_iceberg_table_via_duckdb(
        "bronze",
        "transactions_dlq",
        "SELECT error_code, COUNT(*) AS cnt FROM {tbl} GROUP BY error_code",
    )
    return (
        int(stats["cnt"]),
        int(stats["distinct_cnt"]),
        {r["error_code"]: int(r["cnt"]) for r in by_code_rows},
    )


def _fetch_bronze_raw_counts() -> tuple[int, int]:
    row = query_iceberg_table_via_duckdb(
        "bronze",
        "transactions_raw",
        "SELECT COUNT(*) AS cnt, COUNT(DISTINCT raw_event_id) AS distinct_cnt FROM {tbl}",
    )[0]
    return int(row["cnt"]), int(row["distinct_cnt"])


def test_sigkill_crash_recovery_zero_loss_zero_duplication(
    ensure_stack_healthy,
    pg_conn,
    kafka_producer,
    producer_config,
) -> None:
    """Real mid-stream SIGKILL + downtime duplicate/poison injection + checkpoint recovery proof."""
    spark_container = CONTAINER_NAMES["spark-streaming"]
    txn_topic = producer_config.txn_topic

    # ------------------------------------------------------------------
    # Step 0: Ensure pipeline starts fully caught up & capture baseline
    # ------------------------------------------------------------------
    wait_for_pipeline_parity(pg_conn, expected_dlq_min=5, timeout=120)
    baseline_pg = fetch_pg_snapshot(pg_conn)
    baseline_raw_cnt, baseline_raw_distinct = _fetch_bronze_raw_counts()
    baseline_dlq_cnt, baseline_dlq_distinct, baseline_dlq_codes = _fetch_dlq_summary()
    baseline_kafka_offset = get_kafka_topic_total_offsets(txn_topic)
    assert baseline_raw_cnt == baseline_raw_distinct
    assert baseline_dlq_cnt == baseline_dlq_distinct

    # ------------------------------------------------------------------
    # Step 1: Pre-crash wave (new burst account + dupes + 5 poison pills)
    # ------------------------------------------------------------------
    wave1 = _inject_chaos_wave(
        pg_conn,
        kafka_producer,
        txn_topic,
        seed=9001,
        valid_count=10,
        late_count=2,
        include_fraud_burst=True,
        duplicates_count=5,
        malformed_count=5,
    )
    assert wave1["burst_account_id"] is not None

    wait_for_pipeline_parity(
        pg_conn,
        expected_raw_min=baseline_raw_cnt + wave1["pg_txns_added"] + wave1["duplicates_sent"] + wave1["malformed_sent"],
        expected_dlq_min=baseline_dlq_cnt + wave1["malformed_sent"],
        expected_burst_accounts=[wave1["burst_account_id"]],
        timeout=150,
    )

    pre_kill_pg = fetch_pg_snapshot(pg_conn)
    pre_kill_raw_cnt, _ = _fetch_bronze_raw_counts()
    pre_kill_dlq_cnt, _, _ = _fetch_dlq_summary()
    pre_kill_silver_offsets = list_spark_checkpoint_offsets("transactions_silver")
    pre_kill_bronze_offsets = list_spark_checkpoint_offsets("transactions_bronze_dlq")
    assert pre_kill_silver_offsets, "Expected active checkpoint offsets for transactions_silver before SIGKILL"
    assert pre_kill_bronze_offsets, "Expected active checkpoint offsets for transactions_bronze_dlq before SIGKILL"

    # ------------------------------------------------------------------
    # Step 2: Inject in-flight wave and immediately SIGKILL Spark!
    # ------------------------------------------------------------------
    inflight_wave = _inject_chaos_wave(
        pg_conn,
        kafka_producer,
        txn_topic,
        seed=9002,
        valid_count=5,
        late_count=0,
        include_fraud_burst=False,
        duplicates_count=2,
        malformed_count=0,
    )
    time.sleep(1.0)
    kill_state = kill_container_sigkill(spark_container)
    assert not kill_state["running"] and kill_state["exit_code"] == 137

    # ------------------------------------------------------------------
    # Step 3: While Spark is DEAD, inject downtime txns, dupes,
    #         replayed PRE-CRASH txns, and 5 poison pills!
    # ------------------------------------------------------------------
    downtime_wave = _inject_chaos_wave(
        pg_conn,
        kafka_producer,
        txn_topic,
        seed=9003,
        valid_count=12,
        late_count=3,
        include_fraud_burst=True,
        duplicates_count=6,
        malformed_count=5,
    )
    assert downtime_wave["burst_account_id"] is not None

    # Replay 5 ALREADY-COMMITTED pre-crash transactions to prove cross-restart dedup
    replayed_pre_crash_cnt = _replay_existing_txns_as_duplicates(
        pg_conn,
        kafka_producer,
        txn_topic,
        wave1["pg_txn_ids"][:5],
    )

    total_new_pg_txns = (
        wave1["pg_txns_added"] + inflight_wave["pg_txns_added"] + downtime_wave["pg_txns_added"]
    )
    total_new_dupes = (
        wave1["duplicates_sent"]
        + inflight_wave["duplicates_sent"]
        + downtime_wave["duplicates_sent"]
        + replayed_pre_crash_cnt
    )
    total_new_malformed = wave1["malformed_sent"] + downtime_wave["malformed_sent"]
    expected_final_kafka_offset = (
        baseline_kafka_offset + total_new_pg_txns + total_new_dupes + total_new_malformed
    )

    # Wait until Debezium WAL CDC finishes delivering all downtime rows to Kafka
    wait_until(
        lambda: (
            get_kafka_topic_total_offsets(txn_topic) >= expected_final_kafka_offset,
            {
                "kafka_offset": get_kafka_topic_total_offsets(txn_topic),
                "expected": expected_final_kafka_offset,
            },
        ),
        description="Debezium CDC flush of during-downtime transactions to Kafka while Spark is dead",
        timeout=90,
        interval=2.0,
    )

    # Confirm Spark is STILL DEAD right before recovery restart
    mid_dead_state = get_container_state(spark_container)
    assert not mid_dead_state["running"], f"Spark unexpectedly auto-restarted: {mid_dead_state}"

    # ------------------------------------------------------------------
    # Step 4: Restart Spark WITHOUT wiping checkpoints & await catch-up
    # ------------------------------------------------------------------
    recovery_info = restart_spark_streaming(timeout=180)
    expected_final_raw = baseline_raw_cnt + total_new_pg_txns + total_new_dupes + total_new_malformed
    expected_final_dlq = baseline_dlq_cnt + total_new_malformed

    burst_accounts = [wave1["burst_account_id"], downtime_wave["burst_account_id"]]
    post_parity = wait_for_pipeline_parity(
        pg_conn,
        expected_raw_min=expected_final_raw,
        expected_dlq_min=expected_final_dlq,
        expected_burst_accounts=burst_accounts,
        timeout=180,
    )

    post_kill_silver_offsets = list_spark_checkpoint_offsets("transactions_silver")
    post_kill_bronze_offsets = list_spark_checkpoint_offsets("transactions_bronze_dlq")
    assert max(post_kill_silver_offsets) > max(pre_kill_silver_offsets), (
        pre_kill_silver_offsets,
        post_kill_silver_offsets,
    )
    assert max(post_kill_bronze_offsets) > max(pre_kill_bronze_offsets), (
        pre_kill_bronze_offsets,
        post_kill_bronze_offsets,
    )

    # ------------------------------------------------------------------
    # Step 5: Verify Zero Data Loss, Zero Double-Counting, DLQ Integrity
    # ------------------------------------------------------------------
    final_pg = fetch_pg_snapshot(pg_conn)
    assert final_pg.txns_count == baseline_pg.txns_count + total_new_pg_txns
    assert final_pg.ledger_imbalance == Decimal("0.0000")

    final_raw_cnt, final_raw_distinct = _fetch_bronze_raw_counts()
    assert final_raw_cnt == final_raw_distinct == expected_final_raw, (
        final_raw_cnt,
        final_raw_distinct,
        expected_final_raw,
    )

    final_dlq_cnt, final_dlq_distinct, final_dlq_codes = _fetch_dlq_summary()
    assert final_dlq_cnt == final_dlq_distinct == expected_final_dlq, (
        final_dlq_cnt,
        final_dlq_distinct,
        expected_final_dlq,
    )
    for err_code in EXPECTED_DLQ_CODES:
        assert final_dlq_codes.get(err_code, 0) == baseline_dlq_codes.get(err_code, 0) + 2, (
            err_code,
            baseline_dlq_codes,
            final_dlq_codes,
        )

    # Exact transaction_id set equality: Postgres == Silver
    silver_txn_id_rows = query_iceberg_table_via_duckdb(
        "silver",
        "transactions",
        "SELECT transaction_id FROM {tbl}",
    )
    silver_txn_ids_list = [r["transaction_id"] for r in silver_txn_id_rows]
    assert len(silver_txn_ids_list) == len(set(silver_txn_ids_list)) == final_pg.txns_count
    assert set(silver_txn_ids_list) == set(final_pg.txn_ids), "Missing or extra txn_ids in Silver!"

    # ------------------------------------------------------------------
    # Step 6: Refresh Iceberg views, re-run dbt run/test, and reconcile!
    # ------------------------------------------------------------------
    refresh_gold_layer(timeout=180)

    gold_txn_id_rows = query_gold_duckdb("SELECT transaction_id FROM gold.fct_transactions")
    gold_txn_ids_list = [r["transaction_id"] for r in gold_txn_id_rows]
    assert len(gold_txn_ids_list) == len(set(gold_txn_ids_list)) == final_pg.txns_count
    assert set(gold_txn_ids_list) == set(final_pg.txn_ids), "Missing or extra txn_ids in Gold!"

    # Verify BOTH new fraud-burst accounts triggered CRITICAL alerts & flagged txns in Gold
    gold_burst_alerts = query_gold_duckdb(
        f"""
        SELECT account_id, alert_type, severity, txn_count,
               CAST(window_total_amount AS DECIMAL(18, 4)) AS window_total_amount,
               CAST(max_single_amount AS DECIMAL(18, 4)) AS max_single_amount
        FROM gold.fct_fraud_alerts
        WHERE account_id IN ('{burst_accounts[0]}', '{burst_accounts[1]}')
          AND alert_type = 'HIGH_VELOCITY_AND_SPIKE'
          AND severity = 'CRITICAL'
        """
    )
    alerted_accts = {r["account_id"] for r in gold_burst_alerts}
    assert alerted_accts == set(burst_accounts), (burst_accounts, gold_burst_alerts)

    for acct_id in burst_accounts:
        flagged = query_gold_duckdb(
            f"""
            SELECT COUNT(*) AS cnt
            FROM gold.fct_transactions
            WHERE account_id = '{acct_id}'
              AND is_fraud_flagged = TRUE
            """
        )[0]
        assert int(flagged["cnt"]) >= FRAUD_BURST_TXN_COUNT, (acct_id, flagged)

    # Zero-Variance Financial Reconciliation Gate (exit code 0, variance 0.0000)
    reconcile_rc, reconcile_report = run_reconciliation_gate()
    assert reconcile_rc == 0, f"Post-recovery reconciliation FAILED (rc={reconcile_rc}): {reconcile_report}"
    assert reconcile_report["status"] == "PASS", reconcile_report
    assert reconcile_report["tolerance"] == "0.0000", reconcile_report
    assert reconcile_report["checks"]["transaction_count_parity"]["diff"] == 0
    assert reconcile_report["checks"]["gross_amount_parity"]["diff"] == "0.0000"
    assert reconcile_report["checks"]["fee_amount_parity"]["diff"] == "0.0000"
    assert reconcile_report["checks"]["currency_status_breakdown"]["discrepancies"] == []
    assert reconcile_report["checks"]["double_entry_ledger_balance"]["ledger_count_diff"] == 0
    assert reconcile_report["checks"]["double_entry_ledger_balance"]["pg_ledger_imbalance"] == "0.0000"
    assert reconcile_report["checks"]["double_entry_ledger_balance"]["gold_ledger_imbalance"] == "0.0000"

    chaos_report = {
        "sigkill_exit_code": kill_state["exit_code"],
        "recovery_health": recovery_info["state"]["health"],
        "baseline_pg_txns": baseline_pg.txns_count,
        "pre_kill_pg_txns": pre_kill_pg.txns_count,
        "final_pg_txns": final_pg.txns_count,
        "new_pg_txns_injected": total_new_pg_txns,
        "duplicates_injected_and_absorbed": total_new_dupes,
        "pre_crash_txns_replayed_during_downtime": replayed_pre_crash_cnt,
        "malformed_injected_and_dlq_routed": total_new_malformed,
        "bronze_raw_before_after": [baseline_raw_cnt, final_raw_cnt],
        "bronze_raw_pre_kill": pre_kill_raw_cnt,
        "bronze_dlq_before_after": [baseline_dlq_cnt, final_dlq_cnt],
        "bronze_dlq_pre_kill": pre_kill_dlq_cnt,
        "bronze_dlq_by_code": final_dlq_codes,
        "checkpoint_silver_max_offset": [max(pre_kill_silver_offsets), max(post_kill_silver_offsets)],
        "checkpoint_bronze_max_offset": [max(pre_kill_bronze_offsets), max(post_kill_bronze_offsets)],
        "fraud_burst_accounts_alerted": sorted(alerted_accts),
        "final_pg_amount": f"{final_pg.txns_amount:.4f}",
        "final_pg_fee": f"{final_pg.txns_fee:.4f}",
        "final_ledger_count": final_pg.ledger_count,
        "reconciliation_status": reconcile_report["status"],
        "reconciliation_gross_diff": reconcile_report["checks"]["gross_amount_parity"]["diff"],
        "reconciliation_fee_diff": reconcile_report["checks"]["fee_amount_parity"]["diff"],
        "post_parity": post_parity,
    }
    print("CHAOS_RECOVERY_PROOF=" + json.dumps(chaos_report, sort_keys=True))
