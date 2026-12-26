"""Domain dataclasses and exact Decimal(18, 4) financial helpers."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any

MONEY_QUANT = Decimal("0.0001")
ZERO_MONEY = Decimal("0.0000")

ACCOUNT_TYPES: tuple[str, ...] = ("CHECKING", "SAVINGS", "CREDIT", "MERCHANT_SETTLEMENT")
ACCOUNT_STATUSES: tuple[str, ...] = ("ACTIVE", "FROZEN", "CLOSED")
RISK_TIERS: tuple[str, ...] = ("LOW", "MEDIUM", "HIGH")
TXN_TYPES: tuple[str, ...] = ("PURCHASE", "REFUND", "TRANSFER", "WITHDRAWAL", "DEPOSIT")
TXN_STATUSES: tuple[str, ...] = ("COMPLETED", "PENDING", "DECLINED", "REVERSED")
ENTRY_TYPES: tuple[str, ...] = ("DEBIT", "CREDIT")
CURRENCIES: tuple[str, ...] = ("USD", "EUR", "GBP")


def to_money(val: Decimal | int | str) -> Decimal:
    """Convert a monetary value to an exact Decimal quantized to 0.0001.

    Explicitly rejects floats and booleans to guarantee zero IEEE-754 precision
    drift anywhere in the FinTech pipeline.
    """
    if isinstance(val, (float, bool)):
        raise TypeError(
            f"Floating-point and boolean values are forbidden for money: {val!r}"
        )
    try:
        dec = val if isinstance(val, Decimal) else Decimal(str(val))
    except (InvalidOperation, ValueError, TypeError) as exc:
        raise ValueError(f"Invalid monetary value: {val!r}") from exc

    if not dec.is_finite():
        raise ValueError(f"Non-finite monetary value is forbidden: {val!r}")

    return dec.quantize(MONEY_QUANT, rounding=ROUND_HALF_UP)


def format_money(val: Decimal | int | str) -> str:
    """Format a monetary value as a fixed 4-decimal-place exact string."""
    return f"{to_money(val):.4f}"


def format_utc_iso(dt: datetime) -> str:
    """Format a datetime as Debezium ZonedTimestamp UTC ISO-8601 string."""
    utc_dt = dt.astimezone(timezone.utc) if dt.tzinfo is not None else dt.replace(tzinfo=timezone.utc)
    return utc_dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


@dataclass(frozen=True)
class Account:
    account_id: str
    customer_id: str
    account_number: str
    account_type: str
    currency: str
    status: str
    credit_limit: Decimal
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class Merchant:
    merchant_id: str
    merchant_name: str
    mcc_code: str
    country_code: str
    risk_tier: str
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class Transaction:
    transaction_id: str
    account_id: str
    merchant_id: str
    transaction_type: str
    status: str
    amount: Decimal
    fee_amount: Decimal
    currency: str
    event_time: datetime
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class LedgerEntry:
    ledger_entry_id: str
    transaction_id: str
    account_id: str
    entry_type: str
    amount: Decimal
    currency: str
    event_time: datetime
    created_at: datetime


@dataclass
class InjectionSummary:
    """Structured summary of an executed chaos producer run."""

    mode: str
    seed: int
    accounts_created: int = 0
    merchants_created: int = 0
    valid_txns: int = 0
    late_txns: int = 0
    fraud_burst_txns: int = 0
    duplicates_sent: int = 0
    malformed_sent: int = 0
    ledger_entries_created: int = 0
    total_pg_amount: Decimal = field(default_factory=lambda: ZERO_MONEY)
    total_pg_fee_amount: Decimal = field(default_factory=lambda: ZERO_MONEY)
    ledger_net_balance: Decimal = field(default_factory=lambda: ZERO_MONEY)
    fraud_burst_accounts: list[str] = field(default_factory=list)

    @property
    def total_pg_txns(self) -> int:
        return self.valid_txns + self.late_txns + self.fraud_burst_txns

    def to_dict(self) -> dict[str, Any]:
        """Serialize summary to a JSON-safe dict preserving exact Decimal strings."""
        return {
            "mode": self.mode,
            "seed": self.seed,
            "accounts_created": self.accounts_created,
            "merchants_created": self.merchants_created,
            "valid_txns": self.valid_txns,
            "late_txns": self.late_txns,
            "fraud_burst_txns": self.fraud_burst_txns,
            "total_pg_txns": self.total_pg_txns,
            "duplicates_sent": self.duplicates_sent,
            "malformed_sent": self.malformed_sent,
            "ledger_entries_created": self.ledger_entries_created,
            "total_pg_amount": format_money(self.total_pg_amount),
            "total_pg_fee_amount": format_money(self.total_pg_fee_amount),
            "ledger_net_balance": format_money(self.ledger_net_balance),
            "fraud_burst_accounts": list(self.fraud_burst_accounts),
        }
