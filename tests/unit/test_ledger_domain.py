"""Unit tests for pure financial domain layer (zero Kafka/DB dependencies)."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal

import pytest
from pydantic import ValidationError
from src.domain.ledger_service import (
    ZERO,
    build_ledger_entries,
    calculate_fee_split,
    validate_refund_matches_paid,
)
from src.domain.schemas import AccountId, Direction, EventType, PaymentEvent


def _make_payload(**overrides: object) -> dict[str, object]:
    base: dict[str, object] = {
        "event_id": "evt_001",
        "idempotency_key": "pay_10001_PAID",
        "payment_id": "pay_10001",
        "event_type": "PAID",
        "merchant_id": "MCH_001",
        "customer_id": "CUST_402",
        "amount": "1500.00",
        "currency": "THB",
        "event_timestamp": "2026-12-17T08:15:00Z",
    }
    base.update(overrides)
    return base


class TestPaymentEventValidation:
    def test_valid_paid_event_parses_decimal_and_utc(self) -> None:
        event = PaymentEvent.model_validate(_make_payload(amount="100.33"))
        assert event.amount == Decimal("100.33")
        assert event.currency == "THB"
        assert event.event_type is EventType.PAID
        assert event.event_timestamp == datetime(2026, 12, 17, 8, 15, 0, tzinfo=UTC)

    @pytest.mark.parametrize(
        "bad_amount",
        [
            0,
            "0.00",
            "-500.00",
            1500.50,  # raw float rejected
            True,
            "100.123",  # > 2 decimals rejected
            "NaN",
            "Infinity",
            "100000000.01",  # exceeds max
            "abc",
        ],
    )
    def test_invalid_amounts_rejected(self, bad_amount: object) -> None:
        with pytest.raises(ValidationError):
            PaymentEvent.model_validate(_make_payload(amount=bad_amount))

    def test_unsupported_currency_rejected(self) -> None:
        with pytest.raises(ValidationError, match="UNSUPPORTED_CURRENCY"):
            PaymentEvent.model_validate(_make_payload(currency="USD"))

    def test_naive_timestamp_rejected(self) -> None:
        with pytest.raises(ValidationError, match="INVALID_TIMESTAMP"):
            PaymentEvent.model_validate(_make_payload(event_timestamp="2026-12-17T08:15:00"))

    def test_extra_fields_forbidden(self) -> None:
        with pytest.raises(ValidationError):
            PaymentEvent.model_validate(_make_payload(unexpected="field"))


class TestDoubleEntryMath:
    @pytest.mark.parametrize(
        ("amount", "expected_merchant", "expected_fee"),
        [
            (Decimal("1000.00"), Decimal("980.00"), Decimal("20.00")),
            (Decimal("100.33"), Decimal("98.32"), Decimal("2.01")),  # 2.0066 -> 2.01
            (Decimal("0.25"), Decimal("0.24"), Decimal("0.01")),  # 0.005 -> 0.01 (ROUND_HALF_UP)
            (Decimal("0.01"), Decimal("0.01"), Decimal("0.00")),  # micro-payment
            (Decimal("999999.99"), Decimal("979999.99"), Decimal("20000.00")),
        ],
    )
    def test_fee_split_exact_sum(
        self, amount: Decimal, expected_merchant: Decimal, expected_fee: Decimal
    ) -> None:
        merchant, fee = calculate_fee_split(amount)
        assert merchant == expected_merchant
        assert fee == expected_fee
        assert merchant + fee == amount

    @pytest.mark.parametrize("amount_str", ["0.01", "0.25", "100.33", "1500.00", "999999.99"])
    def test_paid_and_refunded_entries_always_sum_to_zero(self, amount_str: str) -> None:
        paid = PaymentEvent.model_validate(_make_payload(event_type="PAID", amount=amount_str))
        refunded = PaymentEvent.model_validate(
            _make_payload(
                event_id="evt_002",
                idempotency_key="pay_10001_REFUNDED",
                event_type="REFUNDED",
                amount=amount_str,
            )
        )

        paid_entries = build_ledger_entries(paid)
        refund_entries = build_ledger_entries(refunded)

        # Each transaction individually sums to 0.00 and has strictly positive leg amounts
        assert sum((e.signed_amount for e in paid_entries), start=ZERO) == ZERO
        assert sum((e.signed_amount for e in refund_entries), start=ZERO) == ZERO
        assert all(e.amount > ZERO for e in paid_entries)
        assert all(e.amount > ZERO for e in refund_entries)

        # Combined net per account after PAID + REFUNDED equals 0.00
        combined = (*paid_entries, *refund_entries)
        for account in AccountId:
            net = sum(
                (e.signed_amount for e in combined if e.account_id is account),
                start=ZERO,
            )
            assert net == ZERO

    def test_paid_leg_directions(self) -> None:
        paid = PaymentEvent.model_validate(_make_payload(event_type="PAID", amount="1000.00"))
        entries = {e.account_id: e for e in build_ledger_entries(paid)}
        assert entries[AccountId.CUSTOMER_CLEARING].direction is Direction.DEBIT
        assert entries[AccountId.CUSTOMER_CLEARING].signed_amount == Decimal("1000.00")
        assert entries[AccountId.MERCHANT_PAYABLE].direction is Direction.CREDIT
        assert entries[AccountId.MERCHANT_PAYABLE].signed_amount == Decimal("-980.00")
        assert entries[AccountId.PLATFORM_FEE].direction is Direction.CREDIT
        assert entries[AccountId.PLATFORM_FEE].signed_amount == Decimal("-20.00")

    def test_micro_payment_omits_zero_fee_leg(self) -> None:
        paid = PaymentEvent.model_validate(_make_payload(event_type="PAID", amount="0.01"))
        entries = build_ledger_entries(paid)
        assert len(entries) == 2
        assert all(e.account_id is not AccountId.PLATFORM_FEE for e in entries)

    def test_validate_refund_matches_paid(self) -> None:
        validate_refund_matches_paid(Decimal("1500.00"), Decimal("1500.00"))
        with pytest.raises(ValueError, match="AMOUNT_MISMATCH_ON_REFUND"):
            validate_refund_matches_paid(Decimal("1500.00"), Decimal("1499.99"))
