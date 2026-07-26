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


def publish_job(payload: dict, key: str, topic: str | None = None,
                partition: int | None = None) -> None:
    """Publish a job ticket to Kafka.

    When `partition` is given, the message is placed on that exact partition —
    we use this to spread a dataset's shards across partitions (and, with the
    round-robin consumer assignor, across distinct workers).
    """
    producer = get_producer()
    kwargs = dict(
        topic=topic or settings.kafka_raw_topic,
        key=key.encode("utf-8"),
        value=json.dumps(payload).encode("utf-8"),
        callback=_delivery_report,
    )
    if partition is not None:
        kwargs["partition"] = partition
    producer.produce(**kwargs)
    # Serve delivery callbacks without blocking the request thread.
    producer.poll(0)


def flush(timeout: float = 5.0) -> None:
    if _producer is not None:
        _producer.flush(timeout)
