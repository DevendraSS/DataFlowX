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


# ---- Cross-shard coordination (one dataset split across many shards) ----

def _k(dataset_id: str) -> str:
    return f"dfx:ds:{dataset_id}:"


def shard_add_written(dataset_id: str, n: int) -> int:
    """Add to the dataset's written-rows counter; returns the new total."""
    return redis_client.incrby(_k(dataset_id) + "written", n)


def shard_get_expected(dataset_id: str) -> int:
    v = redis_client.get(_k(dataset_id) + "expected")
    return int(v) if v else 0


def shard_add_result(dataset_id: str, valid: int, invalid: int) -> None:
    """Accumulate this shard's valid/invalid counts into the dataset totals."""
    pipe = redis_client.pipeline()
    pipe.incrby(_k(dataset_id) + "valid", valid)
    pipe.incrby(_k(dataset_id) + "invalid", invalid)
    pipe.execute()


def shard_mark_failed(dataset_id: str) -> None:
    redis_client.set(_k(dataset_id) + "failed", 1, keepttl=True)


def shard_finish(dataset_id: str) -> int:
    """Mark one shard done; returns the number of shards still remaining."""
    return redis_client.decr(_k(dataset_id) + "remaining")


def shard_read_totals(dataset_id: str) -> tuple[int, int, bool]:
    k = _k(dataset_id)
    valid = int(redis_client.get(k + "valid") or 0)
    invalid = int(redis_client.get(k + "invalid") or 0)
    failed = bool(int(redis_client.get(k + "failed") or 0))
    return valid, invalid, failed
