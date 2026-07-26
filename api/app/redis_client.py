"""Shared Redis connection for reading live worker progress + telemetry."""
import time

import redis

from app.config import settings

redis_client = redis.Redis(
    host=settings.redis_host,
    port=settings.redis_port,
    decode_responses=True,
)

RECORDS_TOTAL_KEY = "stats:records_processed_total"
HEARTBEAT_FRESH = 15  # seconds


def get_progress(dataset_id: str) -> dict:
    """Return the live progress hash a worker writes for a dataset."""
    return redis_client.hgetall(f"progress:{dataset_id}")


def list_workers() -> list[dict]:
    """Return currently-active workers and their telemetry."""
    now = int(time.time())
    workers = []
    for key in redis_client.scan_iter(match="dfx:worker:*", count=100):
        data = redis_client.hgetall(key)
        if not data:
            continue
        last_seen = int(data.get("last_seen", 0))
        if now - last_seen > HEARTBEAT_FRESH:
            continue  # stale; treat as dead
        workers.append(
            {
                "id": key.split(":", 2)[-1],
                "cpu": float(data.get("cpu", 0)),
                "records": int(data.get("records", 0)),
                "last_seen": last_seen,
            }
        )
    return sorted(workers, key=lambda w: w["id"])


def get_records_total() -> int:
    val = redis_client.get(RECORDS_TOTAL_KEY)
    return int(val) if val else 0


def init_dataset_shards(dataset_id: str, num_shards: int, expected_rows: int,
                        ttl: int = 3600) -> None:
    """Initialize the cross-shard coordination counters for a dataset."""
    k = f"dfx:ds:{dataset_id}:"
    pipe = redis_client.pipeline()
    pipe.set(k + "remaining", num_shards, ex=ttl)
    pipe.set(k + "valid", 0, ex=ttl)
    pipe.set(k + "invalid", 0, ex=ttl)
    pipe.set(k + "written", 0, ex=ttl)
    pipe.set(k + "failed", 0, ex=ttl)
    pipe.set(k + "expected", expected_rows, ex=ttl)
    pipe.execute()
