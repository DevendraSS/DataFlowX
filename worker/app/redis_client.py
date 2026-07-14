"""Redis helpers for live processing progress + worker telemetry.

Key layout:
  progress:<dataset_id>        hash   live per-dataset progress (read by API/WS)
  dfx:worker:<worker_id>       hash   {last_seen, cpu, records} + TTL heartbeat
  stats:records_processed_total  int  monotonically increasing record counter
"""
import time

import redis

from app.config import settings

redis_client = redis.Redis(
    host=settings.redis_host,
    port=settings.redis_port,
    decode_responses=True,
)

PROGRESS_TTL = 3600       # keep progress keys for 1 hour
HEARTBEAT_TTL = 15        # a worker is "active" if seen in the last 15s
RECORDS_TOTAL_KEY = "stats:records_processed_total"


def set_progress(dataset_id: str, **fields) -> None:
    """Update the live progress hash for a dataset (read by the API/WebSocket)."""
    key = f"progress:{dataset_id}"
    redis_client.hset(key, mapping={k: str(v) for k, v in fields.items()})
    redis_client.expire(key, PROGRESS_TTL)


def heartbeat(worker_id: str, cpu: float, records: int) -> None:
    """Publish a worker liveness/telemetry beat with a short TTL."""
    key = f"dfx:worker:{worker_id}"
    redis_client.hset(
        key,
        mapping={
            "last_seen": str(int(time.time())),
            "cpu": f"{cpu:.1f}",
            "records": str(records),
        },
    )
    redis_client.expire(key, HEARTBEAT_TTL)


def incr_records(n: int) -> None:
    """Add to the global processed-records counter (drives throughput metrics)."""
    if n:
        redis_client.incrby(RECORDS_TOTAL_KEY, n)
