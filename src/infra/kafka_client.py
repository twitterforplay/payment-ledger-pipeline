"""Kafka Producer, Manual-Commit Consumer, and DLQ Publisher wrappers."""

from __future__ import annotations

from typing import Any

from confluent_kafka import Consumer, KafkaException, Message, Producer

from src.logging_config import get_logger

logger = get_logger(__name__)


def create_producer(bootstrap_servers: str) -> Producer:
    """Create a Kafka Producer tuned for durability and batching."""
    return Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
            "compression.type": "lz4",
        }
    )


def create_consumer(
    bootstrap_servers: str,
    group_id: str,
    topic: str,
) -> Consumer:
    """Create a manual-commit Kafka Consumer subscribed to `topic`."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": group_id,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        }
    )
    consumer.subscribe([topic])
    return consumer


def publish_dlq(
    producer: Producer,
    dlq_topic: str,
    key: str | None,
    raw_payload: str,
    error_reason: str,
) -> None:
    """Publish a failed message to the Kafka DLQ topic with error metadata headers."""
    headers: list[tuple[str, str | bytes | None]] = [("error_reason", error_reason.encode("utf-8"))]
    producer.produce(
        topic=dlq_topic,
        key=key.encode("utf-8") if key else None,
        value=raw_payload.encode("utf-8"),
        headers=headers,
        on_delivery=delivery_callback,
    )
    producer.poll(0)


def delivery_callback(err: Any, msg: Message) -> None:
    """Fail loudly on a lost message (confluent-kafka re-raises this from poll()/flush())."""
    if err is not None:
        logger.error("kafka_delivery_failed", error=str(err), topic=msg.topic())
        raise KafkaException(err)
