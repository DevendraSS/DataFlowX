"""Prometheus /metrics endpoint and a friendly JSON /stats endpoint."""
from fastapi import APIRouter, Depends, Response
from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    generate_latest,
)
from sqlalchemy.orm import Session

from app.database import get_db
from app.stats import gather_stats

router = APIRouter(tags=["monitoring"])


@router.get("/stats")
def stats(db: Session = Depends(get_db)):
    """Aggregate platform stats as JSON (consumed by the React dashboard)."""
    return gather_stats(db)


@router.get("/metrics")
def metrics(db: Session = Depends(get_db)):
    """Prometheus exposition format. A fresh registry is built per scrape so
    values always reflect current DB + Redis state."""
    s = gather_stats(db)
    reg = CollectorRegistry()

    g_datasets = Gauge(
        "dataflowx_datasets", "Datasets by status", ["status"], registry=reg
    )
    for status, count in s["datasets"].items():
        g_datasets.labels(status=status).set(count)

    g_jobs = Gauge("dataflowx_jobs", "Jobs by status", ["status"], registry=reg)
    for status, count in s["jobs"].items():
        g_jobs.labels(status=status).set(count)

    Gauge("dataflowx_queue_backlog", "Jobs not yet finished", registry=reg).set(
        s["queue_backlog"]
    )
    Gauge("dataflowx_active_workers", "Active worker count", registry=reg).set(
        s["active_workers"]
    )
    Gauge("dataflowx_avg_cpu_percent", "Average worker CPU %", registry=reg).set(
        s["avg_cpu_percent"]
    )
    Gauge("dataflowx_failed_jobs", "Failed + dead-letter jobs", registry=reg).set(
        s["failed_jobs"]
    )

    g_cpu = Gauge(
        "dataflowx_worker_cpu_percent", "Per-worker CPU %", ["worker"], registry=reg
    )
    for w in s["workers"]:
        g_cpu.labels(worker=w["id"]).set(w["cpu"])

    c_records = Counter(
        "dataflowx_records_processed", "Total records processed", registry=reg
    )
    c_records.inc(s["records_processed_total"])

    c_retries = Counter(
        "dataflowx_job_retries", "Total job retries", registry=reg
    )
    c_retries.inc(s["total_retries"])

    return Response(generate_latest(reg), media_type=CONTENT_TYPE_LATEST)
