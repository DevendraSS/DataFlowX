"""DataFlowX Worker — a Kafka Consumer in the Producer-Consumer pipeline.

Each worker:
  * subscribes to the raw-data-jobs topic (Kafka assigns it partitions),
  * processes each job with an in-process retry loop,
  * pushes poison messages to the Dead Letter Queue after MAX_RETRIES,
  * commits offsets manually for at-least-once delivery.

Scale horizontally with:  docker compose up -d --scale worker=N
"""
import json
import logging
import signal
import socket
import threading
from datetime import datetime, timezone

import psutil
from confluent_kafka import Consumer, KafkaError

from app.config import settings
from app.database import Base, SessionLocal, engine
from app.dlq import send_to_dlq
from app.models import Dataset, Job, Status
from app.processing import process_dataset
from app.redis_client import heartbeat, set_progress

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("dataflowx.worker")

WORKER_ID = socket.gethostname()
_running = True
_records_done = 0  # total records this worker has processed (for telemetry)


def _heartbeat_loop():
    """Publish CPU + liveness telemetry to Redis every few seconds so the
    dashboard can count active workers and show per-worker CPU."""
    psutil.cpu_percent()  # prime the first (throwaway) reading
    while _running:
        try:
            cpu = psutil.cpu_percent(interval=None)
            heartbeat(WORKER_ID, cpu=cpu, records=_records_done)
        except Exception as exc:  # noqa: BLE001
            logger.debug("heartbeat failed: %s", exc)
        # Sleep in short slices so shutdown is responsive
        for _ in range(5):
            if not _running:
                break
            threading.Event().wait(1)


def _shutdown(*_):
    global _running
    logger.info("Shutdown signal received; finishing current message...")
    _running = False


def _now():
    return datetime.now(timezone.utc)


def _set_job_status(job_id, **values):
    db = SessionLocal()
    try:
        db.query(Job).filter(Job.id == job_id).update(values)
        db.commit()
    finally:
        db.close()


def _set_dataset_status(dataset_id, **values):
    db = SessionLocal()
    try:
        db.query(Dataset).filter(Dataset.id == dataset_id).update(values)
        db.commit()
    finally:
        db.close()


def handle_message(payload: dict) -> None:
    job_id = payload["job_id"]
    dataset_id = payload["dataset_id"]

    _set_job_status(
        job_id, status=Status.PROCESSING, worker_id=WORKER_ID, started_at=_now()
    )
    _set_dataset_status(dataset_id, status=Status.PROCESSING)

    global _records_done
    last_error = None
    for attempt in range(1, settings.max_retries + 1):
        try:
            written = process_dataset(payload, WORKER_ID)
            _records_done += written
            _set_job_status(
                job_id,
                status=Status.COMPLETED,
                retries=attempt - 1,
                finished_at=_now(),
                error=None,
            )
            return
        except Exception as exc:  # noqa: BLE001 - we want to catch everything here
            last_error = f"{type(exc).__name__}: {exc}"
            logger.warning(
                "Job %s attempt %s/%s failed: %s",
                job_id, attempt, settings.max_retries, last_error,
            )
            _set_job_status(job_id, retries=attempt)
            set_progress(dataset_id, status="retrying", attempt=attempt, error=last_error)

    # All retries exhausted -> Dead Letter Queue
    send_to_dlq(payload, last_error or "unknown error")
    _set_job_status(
        job_id, status=Status.DEAD_LETTER, finished_at=_now(), error=last_error
    )
    _set_dataset_status(dataset_id, status=Status.FAILED, error=last_error)
    set_progress(dataset_id, status="dead_letter", error=last_error)


def main():
    signal.signal(signal.SIGINT, _shutdown)
    signal.signal(signal.SIGTERM, _shutdown)

    # Ensure tables exist (the API also does this; harmless if already created).
    Base.metadata.create_all(bind=engine)

    # Start publishing telemetry heartbeats in the background.
    hb = threading.Thread(target=_heartbeat_loop, daemon=True)
    hb.start()

    consumer = Consumer(
        {
            "bootstrap.servers": settings.kafka_bootstrap_servers,
            "group.id": settings.kafka_consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
        }
    )
    consumer.subscribe([settings.kafka_raw_topic])
    logger.info(
        "Worker %s listening on '%s' (group '%s')",
        WORKER_ID, settings.kafka_raw_topic, settings.kafka_consumer_group,
    )

    try:
        while _running:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                logger.error("Consumer error: %s", msg.error())
                continue

            try:
                payload = json.loads(msg.value().decode("utf-8"))
                logger.info("Received job %s", payload.get("job_id"))
                handle_message(payload)
            except Exception as exc:  # noqa: BLE001
                logger.exception("Unhandled error processing message: %s", exc)
            finally:
                # Commit offset so we don't reprocess (job is done or DLQ'd).
                consumer.commit(msg, asynchronous=False)
    finally:
        consumer.close()
        logger.info("Worker %s stopped.", WORKER_ID)


if __name__ == "__main__":
    main()
