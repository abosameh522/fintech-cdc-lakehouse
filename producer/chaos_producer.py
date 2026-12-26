"""FinTech OLTP Generator & Chaos Producer.

Commits valid transactions, late-arriving valid transactions (2–4 min backdated),
and intentional fraud velocity bursts to PostgreSQL inside ACID transactions
paired with balanced double-entry ledger entries.

Publishes duplicate Debezium transaction envelopes and malformed/poison-pill
messages directly to Kafka to stress-test Spark deduplication and DLQ routing.
"""

from __future__ import annotations

import argparse
import json
import logging
import random
import sys
import time
import uuid
from collections.abc import Sequence
from datetime import datetime, timedelta, timezone
from decimal import Decimal
from typing import Any

from producer.config import ProducerConfig, load_config
from producer.models import (
    ACCOUNT_TYPES,
    CURRENCIES,
    RISK_TIERS,
    TXN_TYPES,
    ZERO_MONEY,
    Account,
    InjectionSummary,
    LedgerEntry,
    Merchant,
    Transaction,
    format_money,
    format_utc_iso,
    to_money,
)

LOGGER = logging.getLogger("producer.chaos_producer")

FRAUD_BURST_TXN_COUNT = 6
FRAUD_SPIKE_MIN_AMOUNT = Decimal("3500.0000")
FRAUD_SPIKE_MAX_AMOUNT = Decimal("4950.0000")

FEE_RATES_BY_TYPE: dict[str, Decimal] = {
    "PURCHASE": Decimal("0.0150"),
    "REFUND": Decimal("0.0000"),
    "TRANSFER": Decimal("0.0050"),
    "WITHDRAWAL": Decimal("0.0100"),
    "DEPOSIT": Decimal("0.0000"),
}

MCC_CODES: tuple[str, ...] = ("5411", "5812", "5999", "4111", "5732", "7995", "4829")
COUNTRY_CODES: tuple[str, ...] = ("US", "GB", "DE", "CA", "SG")


def _deterministic_uuid(rng: random.Random) -> str:
    """Generate a reproducible RFC 4122 v4-formatted UUID from a seeded RNG."""
    value = rng.getrandbits(128)
    value = (value & ~(0xF << 76)) | (0x4 << 76)
    value = (value & ~(0x3 << 62)) | (0x2 << 62)
    return str(uuid.UUID(int=value))


def _random_money(rng: random.Random, min_cents: int, max_cents: int) -> Decimal:
    """Generate an exact Decimal(18, 4) amount strictly from integers (no floats)."""
    cents = rng.randint(min_cents, max_cents)
    dollars, rem_cents = divmod(cents, 100)
    return to_money(f"{dollars}.{rem_cents:02d}00")


def _compute_fee(txn_type: str, amount: Decimal) -> Decimal:
    rate = FEE_RATES_BY_TYPE.get(txn_type, Decimal("0.0000"))
    return to_money(amount * rate)


def generate_accounts(count: int, rng: random.Random, now: datetime) -> list[Account]:
    """Generate realistic FinTech accounts with exact Decimal credit limits."""
    accounts: list[Account] = []
    for idx in range(count):
        account_id = _deterministic_uuid(rng)
        customer_id = _deterministic_uuid(rng)
        account_type = "MERCHANT_SETTLEMENT" if idx == 0 else rng.choice(ACCOUNT_TYPES)
        currency = CURRENCIES[idx % len(CURRENCIES)] if idx < len(CURRENCIES) else rng.choice(CURRENCIES)
        credit_limit = (
            _random_money(rng, 100_000, 5_000_000)
            if account_type == "CREDIT"
            else ZERO_MONEY
        )
        accounts.append(
            Account(
                account_id=account_id,
                customer_id=customer_id,
                account_number=f"ACCT-{account_id.replace('-', '')[:12].upper()}",
                account_type=account_type,
                currency=currency,
                status="ACTIVE",
                credit_limit=credit_limit,
                created_at=now,
                updated_at=now,
            )
        )
    return accounts


def generate_merchants(count: int, rng: random.Random, now: datetime) -> list[Merchant]:
    """Generate realistic merchants with deterministic names when seeded."""
    from faker import Faker

    fake = Faker()
    fake.seed_instance(rng.randint(0, 2**31 - 1))

    merchants: list[Merchant] = []
    for _ in range(count):
        merchants.append(
            Merchant(
                merchant_id=_deterministic_uuid(rng),
                merchant_name=fake.company()[:120],
                mcc_code=rng.choice(MCC_CODES),
                country_code=rng.choice(COUNTRY_CODES),
                risk_tier=rng.choice(RISK_TIERS),
                created_at=now,
                updated_at=now,
            )
        )
    return merchants


def build_ledger_pair(
    txn: Transaction,
    counterparty_account_id: str,
    rng: random.Random,
) -> tuple[LedgerEntry, LedgerEntry]:
    """Build a balanced double-entry (DEBIT + CREDIT) pair for a COMPLETED txn."""
    debit = LedgerEntry(
        ledger_entry_id=_deterministic_uuid(rng),
        transaction_id=txn.transaction_id,
        account_id=txn.account_id,
        entry_type="DEBIT",
        amount=txn.amount,
        currency=txn.currency,
        event_time=txn.event_time,
        created_at=txn.created_at,
    )
    credit = LedgerEntry(
        ledger_entry_id=_deterministic_uuid(rng),
        transaction_id=txn.transaction_id,
        account_id=counterparty_account_id,
        entry_type="CREDIT",
        amount=txn.amount,
        currency=txn.currency,
        event_time=txn.event_time,
        created_at=txn.created_at,
    )
    return debit, credit


def _choose_counterparty(accounts: Sequence[Account], source_account: Account, rng: random.Random) -> Account:
    if len(accounts) <= 1:
        return source_account
    candidates = [a for a in accounts if a.account_id != source_account.account_id]
    return rng.choice(candidates)


def build_transaction(
    *,
    account: Account,
    merchant: Merchant,
    event_time: datetime,
    now: datetime,
    rng: random.Random,
    amount: Decimal | None = None,
    status: str | None = None,
    txn_type: str | None = None,
) -> Transaction:
    """Create a validated Transaction domain object using exact Decimals."""
    resolved_type = txn_type or rng.choice(TXN_TYPES)
    if status is None:
        roll = rng.randint(1, 100)
        if roll <= 80:
            resolved_status = "COMPLETED"
        elif roll <= 90:
            resolved_status = "PENDING"
        elif roll <= 95:
            resolved_status = "DECLINED"
        else:
            resolved_status = "REVERSED"
    else:
        resolved_status = status

    resolved_amount = to_money(amount) if amount is not None else _random_money(rng, 500, 75_000)
    fee_amount = _compute_fee(resolved_type, resolved_amount)

    return Transaction(
        transaction_id=_deterministic_uuid(rng),
        account_id=account.account_id,
        merchant_id=merchant.merchant_id,
        transaction_type=resolved_type,
        status=resolved_status,
        amount=resolved_amount,
        fee_amount=fee_amount,
        currency=account.currency,
        event_time=event_time,
        created_at=now,
        updated_at=now,
    )


def build_debezium_transaction_envelope(txn: Transaction, op: str = "c") -> dict[str, Any]:
    """Build a Debezium JSON envelope matching decimal.handling.mode=string."""
    ts_ms = int(txn.updated_at.astimezone(timezone.utc).timestamp() * 1000)
    return {
        "before": None,
        "after": {
            "transaction_id": txn.transaction_id,
            "account_id": txn.account_id,
            "merchant_id": txn.merchant_id,
            "transaction_type": txn.transaction_type,
            "status": txn.status,
            "amount": format_money(txn.amount),
            "fee_amount": format_money(txn.fee_amount),
            "currency": txn.currency,
            "event_time": format_utc_iso(txn.event_time),
            "created_at": format_utc_iso(txn.created_at),
            "updated_at": format_utc_iso(txn.updated_at),
        },
        "source": {
            "version": "2.7.3.Final",
            "connector": "postgresql",
            "name": "fintech",
            "ts_ms": ts_ms,
            "snapshot": "false",
            "db": "fintech_oltp",
            "schema": "public",
            "table": "transactions",
        },
        "op": op,
        "ts_ms": ts_ms,
        "transaction": None,
    }


def build_malformed_payload(index: int, now: datetime) -> tuple[bytes, bytes]:
    """Return (kafka_key_bytes, kafka_value_bytes) for diverse poison-pill archetypes."""
    ts_str = format_utc_iso(now)
    ts_ms = int(now.astimezone(timezone.utc).timestamp() * 1000)
    archetype = index % 5
    key_bytes = f"poison-pill-{index}".encode("utf-8")

    if archetype == 0:
        # Broken JSON syntax -> MALFORMED_JSON
        payload = f'{{"op":"c","broken_json":true,"seq":{index},"amount":'.encode("utf-8")
        return key_bytes, payload

    if archetype == 1:
        # Missing required field transaction_id -> MISSING_REQUIRED_FIELD
        envelope = {
            "before": None,
            "after": {
                "account_id": str(uuid.UUID(int=index + 1)),
                "merchant_id": str(uuid.UUID(int=index + 1001)),
                "transaction_type": "PURCHASE",
                "status": "COMPLETED",
                "amount": "25.0000",
                "fee_amount": "0.3750",
                "currency": "USD",
                "event_time": ts_str,
                "created_at": ts_str,
                "updated_at": ts_str,
            },
            "source": {"table": "transactions", "db": "fintech_oltp", "schema": "public"},
            "op": "c",
            "ts_ms": ts_ms,
        }
        return key_bytes, json.dumps(envelope).encode("utf-8")

    if archetype == 2:
        # Non-numeric decimal amount -> INVALID_DECIMAL
        envelope = {
            "before": None,
            "after": {
                "transaction_id": str(uuid.UUID(int=index + 2001)),
                "account_id": str(uuid.UUID(int=index + 1)),
                "merchant_id": str(uuid.UUID(int=index + 1001)),
                "transaction_type": "PURCHASE",
                "status": "COMPLETED",
                "amount": "NOT_A_DECIMAL",
                "fee_amount": "0.0000",
                "currency": "USD",
                "event_time": ts_str,
                "created_at": ts_str,
                "updated_at": ts_str,
            },
            "source": {"table": "transactions", "db": "fintech_oltp", "schema": "public"},
            "op": "c",
            "ts_ms": ts_ms,
        }
        return key_bytes, json.dumps(envelope).encode("utf-8")

    if archetype == 3:
        # Negative amount -> INVALID_AMOUNT
        envelope = {
            "before": None,
            "after": {
                "transaction_id": str(uuid.UUID(int=index + 3001)),
                "account_id": str(uuid.UUID(int=index + 1)),
                "merchant_id": str(uuid.UUID(int=index + 1001)),
                "transaction_type": "PURCHASE",
                "status": "COMPLETED",
                "amount": "-99.5000",
                "fee_amount": "0.0000",
                "currency": "USD",
                "event_time": ts_str,
                "created_at": ts_str,
                "updated_at": ts_str,
            },
            "source": {"table": "transactions", "db": "fintech_oltp", "schema": "public"},
            "op": "c",
            "ts_ms": ts_ms,
        }
        return key_bytes, json.dumps(envelope).encode("utf-8")

    # archetype == 4: Invalid timestamp -> INVALID_TIMESTAMP
    envelope = {
        "before": None,
        "after": {
            "transaction_id": str(uuid.UUID(int=index + 4001)),
            "account_id": str(uuid.UUID(int=index + 1)),
            "merchant_id": str(uuid.UUID(int=index + 1001)),
            "transaction_type": "PURCHASE",
            "status": "COMPLETED",
            "amount": "49.9900",
            "fee_amount": "0.7500",
            "currency": "USD",
            "event_time": "not-a-valid-timestamp",
            "created_at": ts_str,
            "updated_at": ts_str,
        },
        "source": {"table": "transactions", "db": "fintech_oltp", "schema": "public"},
        "op": "c",
        "ts_ms": ts_ms,
    }
    return key_bytes, json.dumps(envelope).encode("utf-8")


def _insert_accounts(cur: Any, accounts: Sequence[Account]) -> int:
    inserted = 0
    for acct in accounts:
        cur.execute(
            """
            INSERT INTO public.accounts (
                account_id, customer_id, account_number, account_type,
                currency, status, credit_limit, created_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (account_id) DO NOTHING
            """,
            (
                acct.account_id,
                acct.customer_id,
                acct.account_number,
                acct.account_type,
                acct.currency,
                acct.status,
                acct.credit_limit,
                acct.created_at,
                acct.updated_at,
            ),
        )
        inserted += cur.rowcount
    return inserted


def _insert_merchants(cur: Any, merchants: Sequence[Merchant]) -> int:
    inserted = 0
    for merch in merchants:
        cur.execute(
            """
            INSERT INTO public.merchants (
                merchant_id, merchant_name, mcc_code, country_code,
                risk_tier, created_at, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (merchant_id) DO NOTHING
            """,
            (
                merch.merchant_id,
                merch.merchant_name,
                merch.mcc_code,
                merch.country_code,
                merch.risk_tier,
                merch.created_at,
                merch.updated_at,
            ),
        )
        inserted += cur.rowcount
    return inserted


def _insert_txn_and_ledger(
    cur: Any,
    txn: Transaction,
    accounts: Sequence[Account],
    rng: random.Random,
) -> int:
    """Insert a transaction and, if COMPLETED, its balanced double-entry ledger pair."""
    cur.execute(
        """
        INSERT INTO public.transactions (
            transaction_id, account_id, merchant_id, transaction_type,
            status, amount, fee_amount, currency, event_time, created_at, updated_at
        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            txn.transaction_id,
            txn.account_id,
            txn.merchant_id,
            txn.transaction_type,
            txn.status,
            txn.amount,
            txn.fee_amount,
            txn.currency,
            txn.event_time,
            txn.created_at,
            txn.updated_at,
        ),
    )

    if txn.status != "COMPLETED":
        return 0

    src_account = next((a for a in accounts if a.account_id == txn.account_id), accounts[0])
    counterparty = _choose_counterparty(accounts, src_account, rng)
    debit, credit = build_ledger_pair(txn, counterparty.account_id, rng)

    for entry in (debit, credit):
        cur.execute(
            """
            INSERT INTO public.ledger_entries (
                ledger_entry_id, transaction_id, account_id, entry_type,
                amount, currency, event_time, created_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            (
                entry.ledger_entry_id,
                entry.transaction_id,
                entry.account_id,
                entry.entry_type,
                entry.amount,
                entry.currency,
                entry.event_time,
                entry.created_at,
            ),
        )
    return 2


def _fetch_existing_accounts(cur: Any) -> list[Account]:
    cur.execute(
        """
        SELECT account_id, customer_id, account_number, account_type,
               currency, status, credit_limit, created_at, updated_at
        FROM public.accounts
        ORDER BY created_at ASC, account_id ASC
        """
    )
    rows = cur.fetchall()
    return [
        Account(
            account_id=str(r[0]),
            customer_id=str(r[1]),
            account_number=str(r[2]),
            account_type=str(r[3]),
            currency=str(r[4]).strip(),
            status=str(r[5]),
            credit_limit=to_money(r[6]),
            created_at=r[7],
            updated_at=r[8],
        )
        for r in rows
    ]


def _fetch_existing_merchants(cur: Any) -> list[Merchant]:
    cur.execute(
        """
        SELECT merchant_id, merchant_name, mcc_code, country_code,
               risk_tier, created_at, updated_at
        FROM public.merchants
        ORDER BY created_at ASC, merchant_id ASC
        """
    )
    rows = cur.fetchall()
    return [
        Merchant(
            merchant_id=str(r[0]),
            merchant_name=str(r[1]),
            mcc_code=str(r[2]).strip(),
            country_code=str(r[3]).strip(),
            risk_tier=str(r[4]),
            created_at=r[5],
            updated_at=r[6],
        )
        for r in rows
    ]


def _create_kafka_producer(bootstrap_servers: str) -> Any:
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=bootstrap_servers.split(","),
        acks="all",
        retries=5,
        linger_ms=10,
    )


def _create_pg_connection(cfg: ProducerConfig) -> Any:
    import psycopg2

    return psycopg2.connect(**cfg.pg_connect_kwargs())


def run_batch(
    cfg: ProducerConfig,
    *,
    accounts_count: int = 10,
    merchants_count: int = 5,
    txns_count: int = 40,
    late_txns_count: int = 5,
    fraud_bursts_count: int = 1,
    duplicates_count: int = 10,
    malformed_count: int = 5,
    seed: int = 42,
    pg_conn: Any | None = None,
    kafka_producer: Any | None = None,
    now_utc: datetime | None = None,
) -> InjectionSummary:
    """Execute a deterministic batch of OLTP records, fraud bursts, and Kafka chaos."""
    rng = random.Random(seed)
    now = now_utc or datetime.now(timezone.utc)
    summary = InjectionSummary(mode="batch", seed=seed)

    owns_pg = pg_conn is None
    owns_kafka = kafka_producer is None and (duplicates_count > 0 or malformed_count > 0)

    conn = pg_conn or _create_pg_connection(cfg)
    producer = kafka_producer
    committed_txns: list[Transaction] = []

    try:
        # 1. Seed accounts and merchants idempotently
        with conn.cursor() as cur:
            if accounts_count > 0:
                new_accounts = generate_accounts(accounts_count, rng, now)
                summary.accounts_created = _insert_accounts(cur, new_accounts)
            if merchants_count > 0:
                new_merchants = generate_merchants(merchants_count, rng, now)
                summary.merchants_created = _insert_merchants(cur, new_merchants)
            all_accounts = _fetch_existing_accounts(cur)
            all_merchants = _fetch_existing_merchants(cur)
        conn.commit()

        if not all_accounts or not all_merchants:
            raise RuntimeError(
                "At least one account and one merchant must exist in PostgreSQL before generating transactions."
            )

        # 2. Normal valid transactions (event_time within the last 60 seconds)
        for _ in range(txns_count):
            acct = rng.choice(all_accounts)
            merch = rng.choice(all_merchants)
            event_time = now - timedelta(seconds=rng.randint(1, 55))
            txn = build_transaction(
                account=acct,
                merchant=merch,
                event_time=event_time,
                now=now,
                rng=rng,
            )
            with conn.cursor() as cur:
                ledger_cnt = _insert_txn_and_ledger(cur, txn, all_accounts, rng)
            conn.commit()
            committed_txns.append(txn)
            summary.valid_txns += 1
            summary.ledger_entries_created += ledger_cnt
            summary.total_pg_amount += txn.amount
            summary.total_pg_fee_amount += txn.fee_amount

        # 3. Late-arriving valid transactions (backdated 2-4 minutes, within 10-min watermark)
        for _ in range(late_txns_count):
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
            with conn.cursor() as cur:
                ledger_cnt = _insert_txn_and_ledger(cur, txn, all_accounts, rng)
            conn.commit()
            committed_txns.append(txn)
            summary.late_txns += 1
            summary.ledger_entries_created += ledger_cnt
            summary.total_pg_amount += txn.amount
            summary.total_pg_fee_amount += txn.fee_amount

        # 4. Intentional Fraud Velocity Bursts (6 txns within 1 min + single spike >= $3500)
        for burst_idx in range(fraud_bursts_count):
            target_account = all_accounts[burst_idx % len(all_accounts)]
            summary.fraud_burst_accounts.append(target_account.account_id)
            burst_start = now - timedelta(seconds=45)
            for i in range(FRAUD_BURST_TXN_COUNT):
                merch = rng.choice(all_merchants)
                event_time = burst_start + timedelta(seconds=i * 5)
                if i == FRAUD_BURST_TXN_COUNT - 1:
                    spike_cents = rng.randint(
                        int(FRAUD_SPIKE_MIN_AMOUNT * 100),
                        int(FRAUD_SPIKE_MAX_AMOUNT * 100),
                    )
                    dollars, rem_cents = divmod(spike_cents, 100)
                    amt = to_money(f"{dollars}.{rem_cents:02d}00")
                else:
                    amt = _random_money(rng, 25_000, 65_000)

                txn = build_transaction(
                    account=target_account,
                    merchant=merch,
                    event_time=event_time,
                    now=now,
                    rng=rng,
                    amount=amt,
                    status="COMPLETED",
                    txn_type="PURCHASE",
                )
                with conn.cursor() as cur:
                    ledger_cnt = _insert_txn_and_ledger(cur, txn, all_accounts, rng)
                conn.commit()
                committed_txns.append(txn)
                summary.fraud_burst_txns += 1
                summary.ledger_entries_created += ledger_cnt
                summary.total_pg_amount += txn.amount
                summary.total_pg_fee_amount += txn.fee_amount

        # Verify double-entry balance directly in PostgreSQL
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT COALESCE(
                    SUM(CASE WHEN entry_type = 'DEBIT' THEN amount ELSE -amount END),
                    0
                )::NUMERIC(18, 4)
                FROM public.ledger_entries
                """
            )
            summary.ledger_net_balance = to_money(cur.fetchone()[0])

        # 5. Publish chaos payloads (duplicates + malformed poison pills) to Kafka
        if owns_kafka:
            producer = _create_kafka_producer(cfg.kafka_bootstrap_servers)

        if producer is not None:
            for dup_idx in range(duplicates_count):
                if not committed_txns:
                    break
                target_txn = committed_txns[dup_idx % len(committed_txns)]
                envelope = build_debezium_transaction_envelope(target_txn, op="c")
                key_bytes = json.dumps({"transaction_id": target_txn.transaction_id}).encode("utf-8")
                value_bytes = json.dumps(envelope).encode("utf-8")
                producer.send(cfg.txn_topic, key=key_bytes, value=value_bytes)
                summary.duplicates_sent += 1

            for bad_idx in range(malformed_count):
                key_bytes, value_bytes = build_malformed_payload(bad_idx, now)
                producer.send(cfg.txn_topic, key=key_bytes, value=value_bytes)
                summary.malformed_sent += 1

            producer.flush(timeout=30)

        return summary
    finally:
        if owns_kafka and producer is not None:
            producer.close()
        if owns_pg:
            conn.close()


def run_continuous(
    cfg: ProducerConfig,
    *,
    accounts_count: int = 10,
    merchants_count: int = 5,
    txns_per_batch: int = 5,
    late_txns_per_batch: int = 1,
    fraud_bursts_per_batch: int = 0,
    duplicates_per_batch: int = 1,
    malformed_per_batch: int = 1,
    seed: int = 42,
    interval_seconds: float = 2.0,
    max_batches: int | None = None,
) -> InjectionSummary:
    """Continuously emit micro-batches of OLTP + chaos events until interrupted."""
    total_summary = InjectionSummary(mode="continuous", seed=seed)
    batch_num = 0
    try:
        while max_batches is None or batch_num < max_batches:
            batch_summary = run_batch(
                cfg,
                accounts_count=accounts_count if batch_num == 0 else 0,
                merchants_count=merchants_count if batch_num == 0 else 0,
                txns_count=txns_per_batch,
                late_txns_count=late_txns_per_batch,
                fraud_bursts_count=fraud_bursts_per_batch if (batch_num % 5 == 0) else 0,
                duplicates_count=duplicates_per_batch,
                malformed_count=malformed_per_batch,
                seed=seed + batch_num,
            )
            total_summary.accounts_created += batch_summary.accounts_created
            total_summary.merchants_created += batch_summary.merchants_created
            total_summary.valid_txns += batch_summary.valid_txns
            total_summary.late_txns += batch_summary.late_txns
            total_summary.fraud_burst_txns += batch_summary.fraud_burst_txns
            total_summary.duplicates_sent += batch_summary.duplicates_sent
            total_summary.malformed_sent += batch_summary.malformed_sent
            total_summary.ledger_entries_created += batch_summary.ledger_entries_created
            total_summary.total_pg_amount += batch_summary.total_pg_amount
            total_summary.total_pg_fee_amount += batch_summary.total_pg_fee_amount
            total_summary.ledger_net_balance = batch_summary.ledger_net_balance
            total_summary.fraud_burst_accounts.extend(batch_summary.fraud_burst_accounts)

            LOGGER.info("batch=%d summary=%s", batch_num, json.dumps(batch_summary.to_dict()))
            batch_num += 1
            if max_batches is None or batch_num < max_batches:
                time.sleep(interval_seconds)
    except KeyboardInterrupt:
        LOGGER.info("Received KeyboardInterrupt; stopping continuous producer cleanly.")
    return total_summary


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="FinTech OLTP Generator & Chaos Producer (exact Decimal(18,4))."
    )
    parser.add_argument(
        "--mode",
        choices=("batch", "continuous"),
        default="batch",
        help="Execution mode: finite deterministic 'batch' or streaming 'continuous'.",
    )
    parser.add_argument("--accounts", type=int, default=10, help="Number of accounts to seed.")
    parser.add_argument("--merchants", type=int, default=5, help="Number of merchants to seed.")
    parser.add_argument("--txns", type=int, default=40, help="Valid transactions per run/batch.")
    parser.add_argument(
        "--late-txns",
        type=int,
        default=5,
        help="Late-arriving valid transactions (2-4 min backdated).",
    )
    parser.add_argument(
        "--fraud-bursts",
        type=int,
        default=1,
        help="Number of fraud velocity bursts (6 txns + >= $3500 spike each).",
    )
    parser.add_argument(
        "--duplicates",
        type=int,
        default=10,
        help="Duplicate Debezium envelopes published directly to Kafka.",
    )
    parser.add_argument(
        "--malformed",
        type=int,
        default=5,
        help="Malformed JSON / poison-pill messages published directly to Kafka.",
    )
    parser.add_argument("--seed", type=int, default=42, help="Deterministic RNG seed.")
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=2.0,
        help="Sleep interval between batches in continuous mode.",
    )
    parser.add_argument(
        "--max-batches",
        type=int,
        default=None,
        help="Optional finite cap on batches in continuous mode.",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        stream=sys.stderr,
    )
    args = build_arg_parser().parse_args(argv)
    cfg = load_config()

    if args.mode == "batch":
        summary = run_batch(
            cfg,
            accounts_count=args.accounts,
            merchants_count=args.merchants,
            txns_count=args.txns,
            late_txns_count=args.late_txns,
            fraud_bursts_count=args.fraud_bursts,
            duplicates_count=args.duplicates,
            malformed_count=args.malformed,
            seed=args.seed,
        )
    else:
        summary = run_continuous(
            cfg,
            accounts_count=args.accounts,
            merchants_count=args.merchants,
            txns_per_batch=args.txns,
            late_txns_per_batch=args.late_txns,
            fraud_bursts_per_batch=args.fraud_bursts,
            duplicates_per_batch=args.duplicates,
            malformed_per_batch=args.malformed,
            seed=args.seed,
            interval_seconds=args.interval_seconds,
            max_batches=args.max_batches,
        )

    print(json.dumps(summary.to_dict()))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
