"""Pure double-entry accounting & financial state-transition rules (zero I/O)."""

from __future__ import annotations

from decimal import ROUND_HALF_UP, Decimal

from src.domain.schemas import (
    CENT,
    AccountId,
    Direction,
    EventType,
    LedgerEntryDraft,
    PaymentEvent,
)

FEE_RATE = Decimal("0.02")
ZERO = Decimal("0.00")


class LedgerRuleError(ValueError):
    """Deterministic business-rule violation: the event belongs in the DLQ, not a retry."""


def calculate_fee_split(amount: Decimal) -> tuple[Decimal, Decimal]:
    """Return (merchant_amount, platform_fee) guaranteeing exact sum == amount.

    Uses ROUND_HALF_UP on platform_fee and derives merchant_amount by subtraction
    so 1-satang rounding drift can never break the double-entry zero-sum invariant.
    """
    if amount <= ZERO:
        raise ValueError("Amount must be strictly positive")

    fee = (amount * FEE_RATE).quantize(CENT, rounding=ROUND_HALF_UP)
    merchant_amount = amount - fee
    return merchant_amount, fee


def build_ledger_entries(event: PaymentEvent) -> tuple[LedgerEntryDraft, ...]:
    """Construct balanced double-entry legs for a PAID or REFUNDED event.

    Omits the PLATFORM_FEE leg when fee rounds to 0.00 (micro-payments < 0.25 THB)
    so every emitted leg satisfies PostgreSQL `CHECK (amount > 0)`.
    """
    merchant_amount, fee = calculate_fee_split(event.amount)

    if event.event_type is EventType.PAID:
        entries: list[LedgerEntryDraft] = [
            LedgerEntryDraft(
                account_id=AccountId.CUSTOMER_CLEARING,
                direction=Direction.DEBIT,
                amount=event.amount,
                signed_amount=event.amount,
            ),
            LedgerEntryDraft(
                account_id=AccountId.MERCHANT_PAYABLE,
                direction=Direction.CREDIT,
                amount=merchant_amount,
                signed_amount=-merchant_amount,
            ),
        ]
        if fee > ZERO:
            entries.append(
                LedgerEntryDraft(
                    account_id=AccountId.PLATFORM_FEE,
                    direction=Direction.CREDIT,
                    amount=fee,
                    signed_amount=-fee,
                )
            )
    elif event.event_type is EventType.REFUNDED:
        entries = [
            LedgerEntryDraft(
                account_id=AccountId.CUSTOMER_CLEARING,
                direction=Direction.CREDIT,
                amount=event.amount,
                signed_amount=-event.amount,
            ),
            LedgerEntryDraft(
                account_id=AccountId.MERCHANT_PAYABLE,
                direction=Direction.DEBIT,
                amount=merchant_amount,
                signed_amount=merchant_amount,
            ),
        ]
        if fee > ZERO:
            entries.append(
                LedgerEntryDraft(
                    account_id=AccountId.PLATFORM_FEE,
                    direction=Direction.DEBIT,
                    amount=fee,
                    signed_amount=fee,
                )
            )
    else:
        raise ValueError(f"Unsupported event_type: {event.event_type}")

    total = sum((entry.signed_amount for entry in entries), start=ZERO)
    if total != ZERO:
        raise ValueError(f"Double-entry invariant violated: sum={total}")

    return tuple(entries)


def validate_refund_matches_paid(paid_amount: Decimal, refund_amount: Decimal) -> None:
    """Ensure full refund amount strictly matches the original PAID amount (V1 rule)."""
    if paid_amount != refund_amount:
        raise LedgerRuleError(
            f"AMOUNT_MISMATCH_ON_REFUND: paid={paid_amount}, refund={refund_amount}"
        )
