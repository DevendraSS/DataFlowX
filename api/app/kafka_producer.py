"""Thin wrapper around a confluent-kafka Producer (the 'Producer' half
of the Producer-Consumer pattern)."""
import json
import logging

from confluent_kafka import Producer

from app.config import settings

logger = logging.getLogger("dataflowx.producer")

_producer: Producer | None = None


def get_producer() -> Producer:
    """Lazily create and reuse a single Producer instance."""
    global _producer
    if _producer is None:
        _producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "client.id": "dataflowx-api",
                "acks": "all",          # wait for full replication ack
                "enable.idempotence": True,
            }
        )
        logger.info("Kafka producer connected to %s", settings.kafka_bootstrap_servers)
    return _producer


def _delivery_report(err, msg):
    if err is not None:
        logger.error("Message delivery failed: %s", err)
    else:
        logger.info(
            "Job published to %s [partition %s] @ offset %s",
            msg.topic(),
            msg.partition(),
            msg.offset(),
        )


def publish_job(payload: dict, key: str, topic: str | None = None) -> None:
    """Publish a job ticket to Kafka.

    The `key` (dataset id) determines the partition, so all messages for a
    given dataset land on the same partition and are processed in order.
    """
    producer = get_producer()
    producer.produce(
        topic=topic or settings.kafka_raw_topic,
        key=key.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        callback=_delivery_report,
    )
    # Serve delivery callbacks without blocking the request thread.
    producer.poll(0)


def flush(timeout: float = 5.0) -> None:
    if _producer is not None:
        _producer.flush(timeout)
