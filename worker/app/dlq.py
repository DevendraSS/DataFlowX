"""Dead Letter Queue producer — jobs that exhaust retries land here so the
main pipeline never gets blocked by a poison message."""
import json
import logging

from confluent_kafka import Producer

from app.config import settings

logger = logging.getLogger("dataflowx.dlq")

_producer: Producer | None = None


def _get_producer() -> Producer:
    global _producer
    if _producer is None:
        _producer = Producer(
            {"bootstrap.servers": settings.kafka_bootstrap_servers,
             "client.id": "dataflowx-worker-dlq"}
        )
    return _producer


def send_to_dlq(payload: dict, error: str) -> None:
    producer = _get_producer()
    dead = {**payload, "error": error}
    producer.produce(
        topic=settings.kafka_dlq_topic,
        key=str(payload.get("dataset_id", "")).encode("utf-8"),
        value=json.dumps(dead).encode("utf-8"),
    )
    producer.flush(5)
    logger.warning("Sent job %s to DLQ: %s", payload.get("job_id"), error)
