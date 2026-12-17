"""Micro-batch Kafka consumer: validate -> persist atomically -> DLQ -> commit offsets."""

from __future__ import annotations

import argparse
import json
import signal
import sys
import time
from dataclasses import dataclass, fields
from types import FrameType
from typing import Any, NamedTuple

import psycopg
from confluent_kafka import Message, Producer
from psycopg_pool import ConnectionPool
from pydantic import ValidationError

from src.config import Settings, get_settings
from src.domain.schemas import PaymentEvent
from src.infra.db import (
    ProcessOutcome,
    create_pool,
    process_valid_event,
    record_dlq_event,
    record_duplicate_event,
)
from src.infra.kafka_client import create_consumer, create_producer, publish_dlq
from src.logging_config import configure_logging, get_logger

logger = get_logger(__name__)

RETRY_BACKOFF_SECONDS = (0.5, 1.0, 2.0, 4.0, 8.0)


@dataclass
class BatchStats:
    messages: int = 0
    settled: int = 0
    duplicates: int = 0
    parked_pending: int = 0
    resolved_pending: int = 0
    dlq: int = 0

    def add(self, other: BatchStats) -> None:
        for f in fields(self):
            setattr(self, f.name, getattr(self, f.name) + getattr(other, f.name))


class ValidEvent(NamedTuple):
    partition: int
    offset: int
    key: str | None
    event: PaymentEvent
    payload: str


class DlqRecord(NamedTuple):
    partition: int
    offset: int
    key: str | None
    payload: str
    reason: str


def process_batch(
    pool: ConnectionPool[psycopg.Connection[Any]],
    dlq_producer: Producer,
    dlq_topic: str,
    messages: list[Message],
) -> BatchStats:
    """Process one micro-batch. Must return before the caller commits Kafka offsets.

    At-least-once delivery + idempotent writes = each payment is posted exactly once.
    """
    valid, rejected = _validate_messages(messages)
    stats, dlq_records = _persist_with_retry(pool, valid, rejected)
    _publish_dlq(dlq_producer, dlq_topic, dlq_records)
    stats.messages = len(valid) + len(rejected)
    return stats


def _validate_messages(messages: list[Message]) -> tuple[list[ValidEvent], list[DlqRecord]]:
    """Schema-validate in memory so malformed payloads never enter the DB transaction."""
    valid: list[ValidEvent] = []
    rejected: list[DlqRecord] = []
    for msg in messages:
        if msg.error() is not None:
            logger.warning("kafka_message_error", error=str(msg.error()))
            continue
        partition, offset, key, payload = _decode_message(msg)
        try:
            event = PaymentEvent.model_validate(json.loads(payload))
        except ValidationError as exc:
            details = "; ".join(f"{'.'.join(map(str, e['loc']))}: {e['msg']}" for e in exc.errors())
            rejected.append(
                DlqRecord(partition, offset, key, payload, f"VALIDATION_ERROR: {details}")
            )
        except (ValueError, RecursionError) as exc:  # bad JSON, or absurdly nested JSON
            rejected.append(DlqRecord(partition, offset, key, payload, f"MALFORMED_JSON: {exc}"))
        else:
            valid.append(ValidEvent(partition, offset, key, event, payload))
    return valid, rejected


def _persist_with_retry(
    pool: ConnectionPool[psycopg.Connection[Any]],
    valid: list[ValidEvent],
    rejected: list[DlqRecord],
) -> tuple[BatchStats, list[DlqRecord]]:
    """One DB transaction per batch. Transient errors retry with backoff and are never DLQ'd."""
    attempt = 0
    while True:
        try:
            with pool.connection() as conn, conn.transaction():
                return _persist_batch(conn, valid, rejected)
        except psycopg.OperationalError as exc:  # connection loss, deadlock, serialization
            if attempt >= len(RETRY_BACKOFF_SECONDS):
                logger.critical("db_infra_error_exhausted", attempts=attempt + 1, error=str(exc))
                raise
            delay = RETRY_BACKOFF_SECONDS[attempt]
            attempt += 1
            logger.warning(
                "db_infra_error_retrying", attempt=attempt, backoff_sec=delay, error=str(exc)
            )
            time.sleep(delay)


def _persist_batch(
    conn: psycopg.Connection[Any],
    valid: list[ValidEvent],
    rejected: list[DlqRecord],
) -> tuple[BatchStats, list[DlqRecord]]:
    stats = BatchStats()
    dlq = list(rejected)

    for item in valid:
        result = process_valid_event(conn, item.event, item.payload, item.partition, item.offset)
        match result.outcome:
            case ProcessOutcome.SETTLED:
                stats.settled += 1
                stats.resolved_pending += result.resolved_pending_count
                if (rej := result.rejected_pending_event) is not None:
                    dlq.append(
                        DlqRecord(
                            rej.kafka_partition,
                            rej.kafka_offset,
                            item.key,
                            rej.raw_payload,
                            rej.error_reason,
                        )
                    )
            case ProcessOutcome.DUPLICATE:
                record_duplicate_event(conn, item.partition, item.offset, item.event)
                stats.duplicates += 1
            case ProcessOutcome.PARKED_PENDING:
                stats.parked_pending += 1
            case ProcessOutcome.DLQ_REJECTED:
                reason = result.reason or "BUSINESS_RULE_REJECTED"
                dlq.append(DlqRecord(item.partition, item.offset, item.key, item.payload, reason))

    for rec in dlq:
        record_dlq_event(conn, rec.partition, rec.offset, rec.payload, rec.reason)
    stats.dlq = len(dlq)
    return stats, dlq


def _publish_dlq(producer: Producer, topic: str, records: list[DlqRecord]) -> None:
    """Mirror DLQ rows to Kafka; every message must be acked before offsets are committed."""
    if not records:
        return
    for rec in records:
        publish_dlq(producer, topic, rec.key, rec.payload, rec.reason)
    remaining = producer.flush(timeout=10.0)
    if remaining:
        raise RuntimeError(f"{remaining} DLQ messages were not acknowledged by Kafka")


def _decode_message(msg: Message) -> tuple[int, int, str | None, str]:
    raw_partition, raw_offset = msg.partition(), msg.offset()
    raw_key, raw_value = msg.key(), msg.value()
    return (
        raw_partition if raw_partition is not None else -1,
        raw_offset if raw_offset is not None else -1,
        raw_key.decode("utf-8", errors="replace") if raw_key is not None else None,
        raw_value.decode("utf-8", errors="replace") if raw_value is not None else "",
    )


def run_consumer(settings: Settings, max_idle_seconds: float | None = None) -> BatchStats:
    """Consume until SIGINT/SIGTERM (or idle timeout); the in-flight batch always finishes."""
    running = True

    def _stop(signum: int, _frame: FrameType | None) -> None:
        nonlocal running
        logger.info("shutdown_signal_received", signal=signum)
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    pool = create_pool(settings.postgres_dsn)
    consumer = create_consumer(
        settings.kafka_bootstrap_servers, settings.kafka_consumer_group, settings.kafka_events_topic
    )
    dlq_producer = create_producer(settings.kafka_bootstrap_servers)

    totals = BatchStats()
    busy_seconds = 0.0
    last_activity = time.monotonic()
    logger.info(
        "consumer_started",
        topic=settings.kafka_events_topic,
        group_id=settings.kafka_consumer_group,
        batch_size=settings.kafka_batch_size,
    )

    try:
        while running:
            messages = consumer.consume(
                num_messages=settings.kafka_batch_size, timeout=settings.kafka_batch_timeout_sec
            )
            if not messages:
                idle = time.monotonic() - last_activity
                if max_idle_seconds is not None and idle >= max_idle_seconds:
                    logger.info("consumer_idle_timeout_reached", idle_sec=max_idle_seconds)
                    break
                continue

            started = time.perf_counter()
            batch = process_batch(pool, dlq_producer, settings.kafka_dlq_topic, messages)
            if batch.messages:  # nothing to commit if the batch held only broker error events
                consumer.commit(asynchronous=False)
            busy_seconds += time.perf_counter() - started
            last_activity = time.monotonic()
            totals.add(batch)
            logger.info("batch_committed", **vars(batch))
    finally:
        logger.info(
            "consumer_stopped",
            busy_sec=round(busy_seconds, 3),
            throughput_eps=round(totals.messages / busy_seconds, 1) if busy_seconds else 0.0,
            **{f"total_{k}": v for k, v in vars(totals).items()},
        )
        consumer.close()
        dlq_producer.flush(timeout=10.0)
        pool.close()

    return totals


def main() -> None:
    parser = argparse.ArgumentParser(description="Real-Time Payment Ledger Consumer Worker")
    parser.add_argument(
        "--max-idle-seconds",
        type=float,
        default=None,
        help="Exit after this many idle seconds (smoke tests / benchmarks only)",
    )
    args = parser.parse_args()

    settings = get_settings()
    configure_logging(settings.log_level)
    try:
        run_consumer(settings, max_idle_seconds=args.max_idle_seconds)
    except Exception:
        logger.exception("consumer_fatal_error")
        sys.exit(1)


if __name__ == "__main__":
    main()
