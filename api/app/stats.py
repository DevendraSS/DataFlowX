"""Aggregate platform statistics from PostgreSQL (job/dataset history) and
Redis (live worker telemetry). Powers /stats, /metrics, and the WebSocket."""
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from app.models import Dataset, Job, Status
from app.redis_client import get_records_total, list_workers

_ALL_STATUSES = [s.value for s in Status]


def gather_stats(db: Session) -> dict:
    # Dataset counts by status
    ds_rows = db.execute(
        select(Dataset.status, func.count()).group_by(Dataset.status)
    ).all()
    datasets = {s: 0 for s in _ALL_STATUSES}
    for status, count in ds_rows:
        datasets[status.value] = count

    # Job counts by status + total retries
    job_rows = db.execute(
        select(Job.status, func.count()).group_by(Job.status)
    ).all()
    jobs = {s: 0 for s in _ALL_STATUSES}
    for status, count in job_rows:
        jobs[status.value] = count
    total_retries = db.scalar(select(func.coalesce(func.sum(Job.retries), 0))) or 0

    # Live worker telemetry from Redis
    workers = list_workers()
    avg_cpu = round(sum(w["cpu"] for w in workers) / len(workers), 1) if workers else 0.0

    # "Queue backlog": jobs accepted but not yet finished
    backlog = jobs["pending"] + jobs["processing"]

    return {
        "datasets": datasets,
        "jobs": jobs,
        "queue_backlog": backlog,
        "active_workers": len(workers),
        "workers": workers,
        "avg_cpu_percent": avg_cpu,
        "failed_jobs": jobs["failed"] + jobs["dead_letter"],
        "total_retries": int(total_retries),
        "records_processed_total": get_records_total(),
        "total_datasets": sum(datasets.values()),
    }
