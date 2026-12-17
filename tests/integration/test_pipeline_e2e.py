"""End-to-end integration tests against real Docker PostgreSQL 16 + Kafka KRaft."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import psycopg
import pytest
from psycopg.errors import RaiseException
from psycopg_pool import ConnectionPool
from src.config import get_settings
from src.consumer import process_batch
from src.infra.db import create_pool
from src.infra.kafka_client import create_producer
from src.reconcile import DiscrepancyType, run_reconciliation
from src.simulator import write_bank_csv


class _FakeKafkaMessage:
    """Minimal Kafka Message adapter for deterministic micro-batch integration tests."""

    def __init__(self, key: str | None, value: str, partition: int, offset: int) -> None:
        self._key = key.encode("utf-8") if key is not None else None
        self._value = value.encode("utf-8")
        self._partition = partition
        self._offset = offset

    def error(self) -> None:
        return None

    def key(self) -> bytes | None:
        return self._key

    def value(self) -> bytes:
        return self._value

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset


def _event_json(
    payment_id: str,
    event_type: str,
    amount: str,
    *,
    idempotency_key: str | None = None,
    event_id: str | None = None,
    currency: str = "THB",
    event_timestamp: str = "2026-12-17T10:00:00Z",
) -> str:
    return json.dumps(
        {
            "event_id": event_id or f"evt_{uuid4().hex[:12]}",
            "idempotency_key": idempotency_key or f"{payment_id}_{event_type}",
            "payment_id": payment_id,
            "event_type": event_type,
            "merchant_id": "MCH_TEST",
            "customer_id": "CUST_TEST",
            "amount": amount,
            "currency": currency,
            "event_timestamp": event_timestamp,
        }
    )


@pytest.fixture
def clean_pool(test_dsn: str) -> Iterator[ConnectionPool[psycopg.Connection[Any]]]:
    """Provide a real PostgreSQL pool against the isolated test DB."""
    pool = create_pool(test_dsn, min_size=1, max_size=4)
    with pool.connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                TRUNCATE TABLE
                    reconciliation_discrepancies,
                    reconciliation_runs,
                    dead_letter_events,
                    duplicate_events,
                    pending_events,
                    ledger_entries,
                    ledger_transactions
                RESTART IDENTITY CASCADE
                """
            )
        conn.commit()
    try:
        yield pool
    finally:
        pool.close()


def test_double_entry_balance_zero_and_db_trigger(
    clean_pool: ConnectionPool[psycopg.Connection[Any]],
) -> None:
    settings = get_settings()
    dlq_producer = create_producer(settings.kafka_bootstrap_servers)

    msgs: list[Any] = [
        _FakeKafkaMessage("p1", _event_json("p1", "PAID", "0.01"), 0, 1),
        _FakeKafkaMessage("p2", _event_json("p2", "PAID", "100.33"), 0, 2),
        _FakeKafkaMessage("p3", _event_json("p3", "PAID", "1500.00"), 0, 3),
        _FakeKafkaMessage("p3", _event_json("p3", "REFUNDED", "1500.00"), 0, 4),
    ]
    stats = process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, msgs)
    assert stats.settled == 4
    assert stats.dlq == 0

    with clean_pool.connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COALESCE(SUM(signed_amount), 0) AS total FROM ledger_entries")
        row = cur.fetchone()
        assert row is not None
        assert Decimal(row["total"]) == Decimal("0.00")

        # Prove DB-level DEFERRABLE zero-sum trigger blocks unbalanced raw SQL at COMMIT
        with pytest.raises(RaiseException, match="Unbalanced double-entry transaction"):
            cur.execute(
                """
                INSERT INTO ledger_transactions (
                    payment_id, idempotency_key, event_id, event_type,
                    merchant_id, customer_id, currency, event_timestamp
                )
                VALUES ('p_bad', 'p_bad_PAID', 'evt_bad', 'PAID',
                        'MCH_1', 'CUST_1', 'THB', NOW())
                RETURNING tx_id
                """
            )
            bad_tx = cur.fetchone()
            assert bad_tx is not None
            cur.execute(
                """
                INSERT INTO ledger_entries (tx_id, account_id, direction, amount, signed_amount)
                VALUES (%s, 'CUSTOMER_CLEARING', 'DEBIT', 100.00, 100.00)
                """,
                (bad_tx["tx_id"],),
            )
            conn.commit()
        conn.rollback()


def test_idempotency_blocks_duplicate(
    clean_pool: ConnectionPool[psycopg.Connection[Any]],
) -> None:
    settings = get_settings()
    dlq_producer = create_producer(settings.kafka_bootstrap_servers)

    payload = _event_json("p_dup", "PAID", "500.00", idempotency_key="p_dup_PAID_KEY")
    msgs: list[Any] = [_FakeKafkaMessage("p_dup", payload, 0, i) for i in range(1, 6)]

    stats = process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, msgs)
    assert stats.settled == 1
    assert stats.duplicates == 4

    with clean_pool.connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS c FROM ledger_transactions WHERE payment_id = 'p_dup'")
        tx_row = cur.fetchone()
        assert tx_row is not None and tx_row["c"] == 1

        cur.execute("SELECT COUNT(*) AS c FROM duplicate_events WHERE payment_id = 'p_dup'")
        dup_row = cur.fetchone()
        assert dup_row is not None and dup_row["c"] == 4


def test_out_of_order_refund_before_paid_and_corrupt_pending_isolation(
    clean_pool: ConnectionPool[psycopg.Connection[Any]],
) -> None:
    settings = get_settings()
    dlq_producer = create_producer(settings.kafka_bootstrap_servers)

    # Case A: Normal out-of-order REFUNDED -> duplicate pending -> extra key DLQ -> PAID resolves
    ref_payload = _event_json("p_ooo", "REFUNDED", "750.50", idempotency_key="p_ooo_R1")
    msgs_a: list[Any] = [
        _FakeKafkaMessage("p_ooo", ref_payload, 1, 10),
        _FakeKafkaMessage("p_ooo", ref_payload, 1, 11),  # same key duplicate while PENDING
        _FakeKafkaMessage(
            "p_ooo",
            _event_json("p_ooo", "REFUNDED", "750.50", idempotency_key="p_ooo_R2"),
            1,
            12,
        ),  # different key while PENDING -> ALREADY_PENDING_REFUND DLQ
        _FakeKafkaMessage("p_ooo", _event_json("p_ooo", "PAID", "750.50"), 1, 13),
    ]
    stats_a = process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, msgs_a)
    assert stats_a.parked_pending == 1
    assert stats_a.duplicates == 1
    assert stats_a.dlq == 1
    assert stats_a.settled == 1
    assert stats_a.resolved_pending == 1

    # Case B: Corrupt pending REFUNDED (wrong amount) must NOT roll back valid PAID
    msgs_b: list[Any] = [
        _FakeKafkaMessage("p_bad_ooo", _event_json("p_bad_ooo", "REFUNDED", "99.00"), 1, 20),
        _FakeKafkaMessage("p_bad_ooo", _event_json("p_bad_ooo", "PAID", "500.00"), 1, 21),
    ]
    stats_b = process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, msgs_b)
    assert stats_b.settled == 1
    assert stats_b.resolved_pending == 0
    assert stats_b.dlq == 1

    with clean_pool.connection() as conn, conn.cursor() as cur:
        cur.execute(
            """
            SELECT COALESCE(SUM(le.signed_amount), 0) AS net
            FROM ledger_transactions lt
            JOIN ledger_entries le ON le.tx_id = lt.tx_id
            WHERE lt.payment_id = 'p_ooo' AND le.account_id = 'CUSTOMER_CLEARING'
            """
        )
        ooo_row = cur.fetchone()
        assert ooo_row is not None and Decimal(ooo_row["net"]) == Decimal("0.00")

        cur.execute("SELECT status FROM pending_events WHERE payment_id = 'p_bad_ooo'")
        bad_row = cur.fetchone()
        assert bad_row is not None and bad_row["status"] == "REJECTED"

        cur.execute("SELECT COUNT(*) AS c FROM ledger_transactions WHERE payment_id = 'p_bad_ooo'")
        paid_row = cur.fetchone()
        assert paid_row is not None and paid_row["c"] == 1

        # Verify DLQ audit trail points to original REFUNDED offset (1, 20), NOT PAID offset (1, 21)
        cur.execute(
            """
            SELECT kafka_partition, kafka_offset
            FROM dead_letter_events
            WHERE error_reason LIKE 'PENDING_REFUND_FAILED%%'
            """
        )
        dlq_audit = cur.fetchone()
        assert dlq_audit is not None
        assert dlq_audit["kafka_partition"] == 1
        assert dlq_audit["kafka_offset"] == 20


def test_malformed_and_invalid_events_routed_to_dlq_without_batch_rollback(
    clean_pool: ConnectionPool[psycopg.Connection[Any]],
) -> None:
    settings = get_settings()
    dlq_producer = create_producer(settings.kafka_bootstrap_servers)

    msgs: list[Any] = [
        _FakeKafkaMessage("p_ok1", _event_json("p_ok1", "PAID", "300.00"), 2, 1),
        _FakeKafkaMessage("p_bad1", "{broken json", 2, 2),
        _FakeKafkaMessage("p_bad_nul", "\x00poison_nul_byte", 2, 7),
        _FakeKafkaMessage("p_bad2", _event_json("p_bad2", "PAID", "-100.00"), 2, 3),
        _FakeKafkaMessage("p_bad3", _event_json("p_bad3", "PAID", "100.00", currency="USD"), 2, 4),
        # Double PAID with different idempotency_key -> ALREADY_PAID DLQ
        _FakeKafkaMessage(
            "p_ok1", _event_json("p_ok1", "PAID", "300.00", idempotency_key="p_ok1_PAID_2"), 2, 5
        ),
        _FakeKafkaMessage("p_ok2", _event_json("p_ok2", "PAID", "400.00"), 2, 6),
    ]
    stats = process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, msgs)
    assert stats.settled == 2
    assert stats.dlq == 5

    with clean_pool.connection() as conn, conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) AS c FROM ledger_transactions")
        tx_row = cur.fetchone()
        assert tx_row is not None and tx_row["c"] == 2

        cur.execute("SELECT COUNT(*) AS c FROM dead_letter_events")
        dlq_row = cur.fetchone()
        assert dlq_row is not None and dlq_row["c"] == 5


def test_append_only_ledger_blocks_update_delete(
    clean_pool: ConnectionPool[psycopg.Connection[Any]],
) -> None:
    settings = get_settings()
    dlq_producer = create_producer(settings.kafka_bootstrap_servers)

    msgs: list[Any] = [_FakeKafkaMessage("p_imm", _event_json("p_imm", "PAID", "200.00"), 3, 1)]
    process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, msgs)

    with clean_pool.connection() as conn, conn.cursor() as cur:
        with pytest.raises(RaiseException, match="append-only"):
            cur.execute("UPDATE ledger_entries SET amount = 1.00 WHERE entry_id > 0")
        conn.rollback()

        with pytest.raises(RaiseException, match="append-only"):
            cur.execute("DELETE FROM ledger_entries WHERE entry_id > 0")
        conn.rollback()

        with pytest.raises(RaiseException, match="append-only"):
            cur.execute(
                "UPDATE ledger_transactions SET currency = 'THB' WHERE payment_id = 'p_imm'"
            )
        conn.rollback()

        with pytest.raises(RaiseException, match="append-only"):
            cur.execute("DELETE FROM ledger_transactions WHERE payment_id = 'p_imm'")
        conn.rollback()


def test_reconciliation_detects_all_discrepancies_and_ignores_netted_refunds(
    clean_pool: ConnectionPool[psycopg.Connection[Any]],
    test_dsn: str,
    tmp_path: Path,
) -> None:
    settings = get_settings()
    dlq_producer = create_producer(settings.kafka_bootstrap_servers)

    msgs: list[Any] = [
        # 1. Matched payment
        _FakeKafkaMessage("p_match", _event_json("p_match", "PAID", "1000.00"), 4, 1),
        # 2. Fully refunded (net 0.00 -> must NOT appear as MISSING_IN_BANK)
        _FakeKafkaMessage("p_ref", _event_json("p_ref", "PAID", "500.00"), 4, 2),
        _FakeKafkaMessage("p_ref", _event_json("p_ref", "REFUNDED", "500.00"), 4, 3),
        # 3. Amount mismatch
        _FakeKafkaMessage("p_mis", _event_json("p_mis", "PAID", "800.00"), 4, 4),
        # 4. Missing in bank
        _FakeKafkaMessage("p_nobank", _event_json("p_nobank", "PAID", "600.00"), 4, 5),
    ]
    process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, msgs)

    csv_path = tmp_path / "bank_test.csv"
    write_bank_csv(
        csv_path,
        [
            ("p_match", Decimal("1000.00"), "THB"),
            ("p_mis", Decimal("750.00"), "THB"),
            ("p_ghost", Decimal("900.00"), "THB"),
        ],
    )

    result = run_reconciliation(csv_path=csv_path, dsn=test_dsn)
    assert result.run_id is not None
    assert len(result.file_hash) == 64
    assert result.matched_count == 1
    assert result.mismatch_count == 3

    by_pid = {d.payment_id: d for d in result.discrepancies}
    assert "p_ref" not in by_pid  # Zero false positive on refunded payment!
    assert by_pid["p_mis"].discrepancy_type is DiscrepancyType.AMOUNT_MISMATCH
    assert by_pid["p_mis"].diff_amount == Decimal("50.00")
    assert by_pid["p_nobank"].discrepancy_type is DiscrepancyType.MISSING_IN_BANK
    assert by_pid["p_nobank"].diff_amount == Decimal("600.00")
    assert by_pid["p_ghost"].discrepancy_type is DiscrepancyType.MISSING_IN_LEDGER
    assert by_pid["p_ghost"].diff_amount == Decimal("-900.00")

    # Verify optional --since / --until time-window filtering excludes out-of-window payments
    old_msg: list[Any] = [
        _FakeKafkaMessage(
            "p_yesterday",
            _event_json("p_yesterday", "PAID", "123.00", event_timestamp="2026-12-16T08:00:00Z"),
            4,
            99,
        )
    ]
    process_batch(clean_pool, dlq_producer, settings.kafka_dlq_topic, old_msg)
    windowed = run_reconciliation(
        csv_path=csv_path,
        dsn=test_dsn,
        since=datetime(2026, 12, 17, 0, 0, 0, tzinfo=UTC),
        until=datetime(2026, 12, 18, 0, 0, 0, tzinfo=UTC),
    )
    windowed_pids = {d.payment_id for d in windowed.discrepancies}
    assert "p_yesterday" not in windowed_pids
