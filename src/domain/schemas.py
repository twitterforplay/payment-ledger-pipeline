"""Pydantic v2 financial event schemas with strict Decimal & UTC enforcement."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation
from enum import StrEnum

from pydantic import BaseModel, ConfigDict, Field, field_validator

MAX_AMOUNT = Decimal("100000000.00")
CENT = Decimal("0.01")
SUPPORTED_CURRENCY = "THB"


class EventType(StrEnum):
    PAID = "PAID"
    REFUNDED = "REFUNDED"


class Direction(StrEnum):
    DEBIT = "DEBIT"
    CREDIT = "CREDIT"


class AccountId(StrEnum):
    CUSTOMER_CLEARING = "CUSTOMER_CLEARING"
    MERCHANT_PAYABLE = "MERCHANT_PAYABLE"
    PLATFORM_FEE = "PLATFORM_FEE"


class PaymentEvent(BaseModel):
    """Canonical payment event contract on Kafka topic `payment.events`."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    event_id: str = Field(min_length=1, max_length=64)
    idempotency_key: str = Field(min_length=1, max_length=128)
    payment_id: str = Field(min_length=1, max_length=64)
    event_type: EventType
    merchant_id: str = Field(min_length=1, max_length=64)
    customer_id: str = Field(min_length=1, max_length=64)
    amount: Decimal
    currency: str = Field(min_length=3, max_length=3)
    event_timestamp: datetime

    @field_validator("event_id", "idempotency_key", "payment_id", "merchant_id", "customer_id")
    @classmethod
    def _reject_blank_strings(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("Identifier fields cannot be blank")
        if not stripped.isprintable():
            raise ValueError("Identifier fields cannot contain control characters")
        return stripped

    @field_validator("amount", mode="before")
    @classmethod
    def _parse_strict_decimal(cls, value: object) -> Decimal:
        # Reject binary floats and booleans to guarantee exact monetary representation.
        if isinstance(value, (bool, float)):
            raise ValueError("INVALID_AMOUNT_TYPE: float/bool not allowed for monetary amounts")
        if not isinstance(value, (str, int, Decimal)):
            raise ValueError("INVALID_AMOUNT_TYPE: amount must be string, int, or Decimal")
        try:
            dec = Decimal(str(value).strip()) if isinstance(value, str) else Decimal(value)
        except InvalidOperation as exc:
            raise ValueError("INVALID_AMOUNT_FORMAT") from exc

        if not dec.is_finite():
            raise ValueError("INVALID_AMOUNT_NON_FINITE")
        if dec <= Decimal("0"):
            raise ValueError("INVALID_AMOUNT_NON_POSITIVE")
        if dec > MAX_AMOUNT:
            raise ValueError("INVALID_AMOUNT_EXCEEDS_MAX")

        exponent = dec.as_tuple().exponent
        if isinstance(exponent, int) and exponent < -2:
            raise ValueError("INVALID_AMOUNT_PRECISION: max 2 decimal places allowed")

        return dec.quantize(CENT)

    @field_validator("currency")
    @classmethod
    def _validate_currency(cls, value: str) -> str:
        normalized = value.strip().upper()
        if normalized != SUPPORTED_CURRENCY:
            raise ValueError(f"UNSUPPORTED_CURRENCY: {normalized}")
        return normalized

    @field_validator("event_timestamp")
    @classmethod
    def _validate_utc_timestamp(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("INVALID_TIMESTAMP: timezone-aware UTC timestamp required")
        return value.astimezone(UTC)


class LedgerEntryDraft(BaseModel):
    """Single debit/credit leg ready for persistence into `ledger_entries`."""

    model_config = ConfigDict(frozen=True)

    account_id: AccountId
    direction: Direction
    amount: Decimal
    signed_amount: Decimal
