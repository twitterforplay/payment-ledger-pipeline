"""PostgreSQL connection pool and transactional ledger repository."""

from __future__ import annotations

import json
from dataclasses import dataclass
from decimal import Decimal
from enum import StrEnum
from typing import Any
from uuid import UUID

import psycopg
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import ValidationError

from src.domain.ledger_service import (
    LedgerRuleError,
    build_ledger_entries,
    validate_refund_matches_paid,
)
from src.domain.schemas import EventType, PaymentEvent

Connection = psycopg.Connection[Any]
Cursor = psycopg.Cursor[Any]

# Deterministic DB errors: retrying can never succeed, so the event goes to the DLQ.
DETERMINISTIC_DB_ERRORS = (psycopg.IntegrityError, psycopg.DataError)


class ProcessOutcome(StrEnum):
    SETTLED = "SETTLED"
    DUPLICATE = "DUPLICATE"
    PARKED_PENDING = "PARKED_PENDING"
    DLQ_REJECTED = "DLQ_REJECTED"


@dataclass(frozen=True)
class RejectedPendingEvent:
    """A parked REFUNDED that failed on settlement; keeps its original Kafka position."""

    kafka_partition: int
    kafka_offset: int
    raw_payload: str
    error_reason: str


@dataclass(frozen=True)
class EventProcessResult:
    outcome: ProcessOutcome
    reason: str | None = None
    resolved_pending_count: int = 0
    rejected_pending_event: RejectedPendingEvent | None = None


def create_pool(dsn: str, min_size: int = 1, max_size: int = 4) -> ConnectionPool[Connection]:
    """Create a psycopg v3 connection pool (non-autocommit, dict rows)."""
    return ConnectionPool(
        conninfo=dsn,
        min_size=min_size,
        max_size=max_size,
        open=True,
        kwargs={"autocommit": False, "row_factory": dict_row},
    )


def process_valid_event(
    conn: Connection,
    event: PaymentEvent,
    raw_payload: str,
    partition: int,
    offset: int,
) -> EventProcessResult:
    """Apply one schema-valid event inside its own SAVEPOINT.

    Deterministic failures (business rules, integrity/data errors) roll back only this event
    and come back as DLQ_REJECTED. Transient infra errors propagate so the caller can retry.
    """
    try:
        with conn.transaction():
            if event.event_type is EventType.REFUNDED:
                return _apply_refund(conn, event, raw_payload, partition, offset)
            return _apply_paid(conn, event)
    except LedgerRuleError as exc:
        return EventProcessResult(ProcessOutcome.DLQ_REJECTED, reason=str(exc))
    except DETERMINISTIC_DB_ERRORS as exc:
        return EventProcessResult(ProcessOutcome.DLQ_REJECTED, reason=_db_reject_reason(exc, event))


def record_duplicate_event(
    conn: Connection, partition: int, offset: int, event: PaymentEvent
) -> None:
    """Audit a blocked duplicate (idempotent on Kafka position, safe to replay)."""
    conn.execute(
        """
        INSERT INTO duplicate_events (
            kafka_partition, kafka_offset, idempotency_key, payment_id, event_type
        )
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
        """,
        (partition, offset, event.idempotency_key, event.payment_id, event.event_type.value),
    )


def record_dlq_event(
    conn: Connection, partition: int, offset: int, raw_payload: str, error_reason: str
) -> None:
    """Audit a dead-lettered message (idempotent on Kafka position, safe to replay)."""
    conn.execute(
        """
        INSERT INTO dead_letter_events (kafka_partition, kafka_offset, raw_payload, error_reason)
        VALUES (%s, %s, %s, %s)
        ON CONFLICT (kafka_partition, kafka_offset) DO NOTHING
        """,
        (partition, offset, _strip_nul(raw_payload), _strip_nul(error_reason)),
    )


def _apply_refund(
    conn: Connection, event: PaymentEvent, raw_payload: str, partition: int, offset: int
) -> EventProcessResult:
    with conn.cursor() as cur:
        paid_amount = _get_paid_amount(cur, event.payment_id)
        if paid_amount is None:
            parked = _park_pending_refund(cur, event, raw_payload, partition, offset)
            return EventProcessResult(
                ProcessOutcome.PARKED_PENDING if parked else ProcessOutcome.DUPLICATE
            )
        validate_refund_matches_paid(paid_amount, event.amount)
        tx_id = _insert_ledger_transaction(cur, event)
    return EventProcessResult(ProcessOutcome.SETTLED if tx_id else ProcessOutcome.DUPLICATE)


def _apply_paid(conn: Connection, event: PaymentEvent) -> EventProcessResult:
    with conn.cursor() as cur:
        tx_id = _insert_ledger_transaction(cur, event)
    if tx_id is None:
        return EventProcessResult(ProcessOutcome.DUPLICATE)

    resolved, rejected = _resolve_pending_refund(conn, event)
    return EventProcessResult(
        ProcessOutcome.SETTLED, resolved_pending_count=resolved, rejected_pending_event=rejected
    )


def _resolve_pending_refund(
    conn: Connection, paid: PaymentEvent
) -> tuple[int, RejectedPendingEvent | None]:
    """Settle a parked out-of-order REFUNDED for this payment, if one is waiting.

    Runs in a nested SAVEPOINT so a bad parked refund is marked REJECTED (and dead-lettered
    with its own Kafka offset) without rolling back the valid PAID.
    """
    with conn.cursor() as cur:
        # Plain FOR UPDATE (not SKIP LOCKED): waiting is safe, silently skipping would orphan it.
        cur.execute(
            """
            SELECT event_id, kafka_partition, kafka_offset, payload
            FROM pending_events
            WHERE payment_id = %s AND status = 'PENDING'
            FOR UPDATE
            """,
            (paid.payment_id,),
        )
        row = cur.fetchone()
    if row is None:
        return 0, None

    try:
        with conn.transaction(), conn.cursor() as cur:
            refund = PaymentEvent.model_validate(row["payload"])
            validate_refund_matches_paid(paid.amount, refund.amount)
            _insert_ledger_transaction(cur, refund)
            _set_pending_status(cur, row["event_id"], "RESOLVED")
    except (LedgerRuleError, ValidationError, *DETERMINISTIC_DB_ERRORS) as exc:
        with conn.cursor() as cur:
            _set_pending_status(cur, row["event_id"], "REJECTED")
        return 0, RejectedPendingEvent(
            kafka_partition=row["kafka_partition"],
            kafka_offset=row["kafka_offset"],
            raw_payload=json.dumps(row["payload"]),
            error_reason=f"PENDING_REFUND_FAILED: {exc}",
        )
    return 1, None


def _insert_ledger_transaction(cur: Cursor, event: PaymentEvent) -> UUID | None:
    """Insert the transaction header + balanced entries.

    Returns None when idempotency_key already exists (replay). A different key for the same
    (payment_id, event_type) raises UniqueViolation, which the caller dead-letters.
    """
    cur.execute(
        """
        INSERT INTO ledger_transactions (
            payment_id, idempotency_key, event_id, event_type,
            merchant_id, customer_id, currency, event_timestamp
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING tx_id
        """,
        (
            event.payment_id,
            event.idempotency_key,
            event.event_id,
            event.event_type.value,
            event.merchant_id,
            event.customer_id,
            event.currency,
            event.event_timestamp,
        ),
    )
    row = cur.fetchone()
    if row is None:
        return None

    tx_id: UUID = row["tx_id"]
    cur.executemany(
        """
        INSERT INTO ledger_entries (tx_id, account_id, direction, amount, signed_amount)
        VALUES (%s, %s, %s, %s, %s)
        """,
        [
            (tx_id, e.account_id.value, e.direction.value, e.amount, e.signed_amount)
            for e in build_ledger_entries(event)
        ],
    )
    return tx_id


def _get_paid_amount(cur: Cursor, payment_id: str) -> Decimal | None:
    cur.execute(
        """
        SELECT le.amount
        FROM ledger_transactions lt
        JOIN ledger_entries le ON le.tx_id = lt.tx_id
        WHERE lt.payment_id = %s
          AND lt.event_type = 'PAID'
          AND le.account_id = 'CUSTOMER_CLEARING'
        """,
        (payment_id,),
    )
    row = cur.fetchone()
    return None if row is None else Decimal(row["amount"])


def _park_pending_refund(
    cur: Cursor, event: PaymentEvent, raw_payload: str, partition: int, offset: int
) -> bool:
    """Store an out-of-order REFUNDED until its PAID arrives. Returns False on replay."""
    cur.execute(
        """
        INSERT INTO pending_events (
            event_id, idempotency_key, payment_id, kafka_partition, kafka_offset, payload
        )
        VALUES (%s, %s, %s, %s, %s, %s::jsonb)
        ON CONFLICT (idempotency_key) DO NOTHING
        RETURNING event_id
        """,
        (event.event_id, event.idempotency_key, event.payment_id, partition, offset, raw_payload),
    )
    return cur.fetchone() is not None


def _set_pending_status(cur: Cursor, event_id: str, status: str) -> None:
    cur.execute(
        "UPDATE pending_events SET status = %s, resolved_at = NOW() WHERE event_id = %s",
        (status, event_id),
    )


def _db_reject_reason(exc: psycopg.Error, event: PaymentEvent) -> str:
    """Map a deterministic DB error to a stable DLQ reason code."""
    constraint = exc.diag.constraint_name or ""
    if constraint == "uq_ledger_tx_payment_event_type":
        return f"ALREADY_{event.event_type.value}"  # ALREADY_PAID / ALREADY_REFUNDED
    if constraint == "uq_pending_payment_open":
        return "ALREADY_PENDING_REFUND"
    return f"{type(exc).__name__}: {constraint or exc.sqlstate}"


def _strip_nul(text: str) -> str:
    # PostgreSQL TEXT cannot store NUL bytes; escaping keeps a poison payload auditable.
    return text.replace("\x00", "\\u0000")
