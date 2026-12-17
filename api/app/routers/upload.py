"""Ingestion endpoints. The API acts as a Producer: it persists the file,
splits it into shards, and hands one job ticket per shard to Kafka so multiple
workers can process a single dataset in parallel."""
import glob
import json
import logging
import math
import os
import uuid

from fastapi import APIRouter, Depends, File, HTTPException, UploadFile
from sqlalchemy.orm import Session

from app.config import settings
from app.database import get_db
from app.kafka_producer import publish_job
from app.models import Dataset, FileType, Job, Status
from app.redis_client import init_dataset_shards
from app.schemas import UploadResponse

logger = logging.getLogger("dataflowx.upload")
router = APIRouter(prefix="/upload", tags=["ingestion"])

MAX_UPLOAD_BYTES = 200 * 1024 * 1024  # 200 MB
MAX_FILENAME_CHARS = 512  # matches datasets.filename column


def _clean_filename(name: str | None, fallback: str) -> str:
    """Drop control characters (Postgres rejects NUL) and cap the length."""
    cleaned = "".join(ch for ch in (name or "") if ch.isprintable()).strip()
    return cleaned[:MAX_FILENAME_CHARS] or fallback


def _check_content(path: str, file_type: FileType) -> None:
    """Cheap sniff so a renamed binary / non-JSON file is refused up front,
    not after 3 worker retries. The extension alone proves nothing."""
    with open(path, "rb") as f:
        head = f.read(8192)
    if b"\x00" in head:
        raise HTTPException(status_code=400, detail="File is binary, not text")
    if file_type == FileType.JSON and head.lstrip()[:1] not in (b"[", b"{"):
        raise HTTPException(
            status_code=400, detail="JSON file must start with '[' or '{'"
        )


def _remove_dataset_files(dataset_id: uuid.UUID) -> None:
    """Delete the source file and any shards written for this dataset."""
    pattern = os.path.join(settings.upload_dir, f"{dataset_id}.*")
    for path in glob.glob(pattern):
        try:
            os.remove(path)
        except OSError as exc:
            logger.warning("Could not remove %s: %s", path, exc)


def _num_shards(total_rows: int) -> int:
    if total_rows <= 0:
        return 1
    n = math.ceil(total_rows / settings.shard_rows)
    return max(1, min(settings.max_shards, n))


def _load_json_records(path: str) -> list:
    """Parse a JSON array or newline-delimited JSON into a list of records."""
    with open(path, "r", encoding="utf-8") as f:
        first = f.read()
    try:
        data = json.loads(first)
        return data if isinstance(data, list) else [data]
    except json.JSONDecodeError:
        records = []
        for line in first.splitlines():
            line = line.strip()
            if line:
                records.append(json.loads(line))  # may raise -> caught by caller
        return records


def _make_shards(src_path: str, file_type: FileType, dataset_id: uuid.UUID):
    """Split the source file into contiguous shard files on disk.
    Returns (total_rows, [(shard_index, shard_path, shard_rows), ...])."""
    shards = []
    if file_type == FileType.CSV:
        with open(src_path, "r", encoding="utf-8", errors="replace") as f:
            lines = f.read().splitlines()
        if not lines:
            return 0, []
        header, data = lines[0], [ln for ln in lines[1:] if ln.strip()]
        total = len(data)
        num = _num_shards(total)
        size = math.ceil(total / num) if total else 0
        for i in range(num):
            chunk = data[i * size:(i + 1) * size]
            if not chunk:
                break
            sp = os.path.join(settings.upload_dir, f"{dataset_id}.shard{i}.csv")
            with open(sp, "w", encoding="utf-8") as g:
                g.write(header + "\n" + "\n".join(chunk) + "\n")
            shards.append((i, sp, len(chunk)))
        return total, shards

    # JSON
    records = _load_json_records(src_path)
    total = len(records)
    num = _num_shards(total)
    size = math.ceil(total / num) if total else 0
    for i in range(num):
        chunk = records[i * size:(i + 1) * size]
        if not chunk:
            break
        sp = os.path.join(settings.upload_dir, f"{dataset_id}.shard{i}.json")
        with open(sp, "w", encoding="utf-8") as g:
            json.dump(chunk, g)
        shards.append((i, sp, len(chunk)))
    return total, shards


def _save_and_enqueue(file: UploadFile, file_type: FileType, db: Session) -> UploadResponse:
    os.makedirs(settings.upload_dir, exist_ok=True)
    dataset_id = uuid.uuid4()
    try:
        return _ingest(file, file_type, db, dataset_id)
    except Exception:
        # Any failure (bad file, too large, DB/Kafka error) must not leave the
        # source file or half-written shards on the shared volume.
        _remove_dataset_files(dataset_id)
        raise


def _ingest(
    file: UploadFile, file_type: FileType, db: Session, dataset_id: uuid.UUID
) -> UploadResponse:
    ext = "csv" if file_type == FileType.CSV else "json"
    src_path = os.path.join(settings.upload_dir, f"{dataset_id}.{ext}")

    # Stream the upload to disk in chunks.
    written = 0
    with open(src_path, "wb") as out:
        while chunk := file.file.read(1024 * 1024):
            written += len(chunk)
            if written > MAX_UPLOAD_BYTES:
                raise HTTPException(status_code=413, detail="File too large (max 200MB)")
            out.write(chunk)
    if written == 0:
        raise HTTPException(status_code=400, detail="Uploaded file is empty")
    _check_content(src_path, file_type)

    # Split into shards (one Kafka job per shard).
    try:
        total_rows, shards = _make_shards(src_path, file_type, dataset_id)
    except RecursionError:
        raise HTTPException(status_code=400, detail="Could not parse file: nested too deeply")
    except (json.JSONDecodeError, ValueError) as exc:
        raise HTTPException(status_code=400, detail=f"Could not parse file: {exc}")
    if not shards:
        raise HTTPException(status_code=400, detail="No data rows found")

    # Persist dataset + one job per shard.
    dataset = Dataset(
        id=dataset_id,
        filename=_clean_filename(file.filename, f"{dataset_id}.{ext}"),
        file_path=src_path,
        file_type=file_type,
        status=Status.PENDING,
    )
    db.add(dataset)
    jobs = [Job(dataset_id=dataset_id, status=Status.PENDING) for _ in shards]
    db.add_all(jobs)
    db.commit()
    for j in jobs:
        db.refresh(j)

    try:
        # Initialize cross-shard coordination counters in Redis.
        init_dataset_shards(
            str(dataset_id), num_shards=len(shards), expected_rows=total_rows
        )

        # Publish one ticket per shard, keyed by job id so shards spread across
        # partitions (and therefore across workers). The ticket carries NO file
        # path: workers derive it from dataset_id + shard_index + file_type, so a
        # forged message can never make a worker read an arbitrary file or URL.
        for (shard_index, _shard_path, _shard_rows), job in zip(shards, jobs):
            publish_job(
                payload={
                    "job_id": str(job.id),
                    "dataset_id": str(dataset_id),
                    "file_type": file_type.value,
                    "shard_index": shard_index,
                    "num_shards": len(shards),
                },
                key=str(job.id),
                # One shard per partition; with round-robin consumers this puts
                # each shard on a different worker.
                partition=shard_index % settings.max_shards,
            )
    except Exception as exc:  # noqa: BLE001
        # The dataset row is already committed; don't leave it PENDING forever.
        logger.exception("Could not enqueue dataset %s", dataset_id)
        dataset.status = Status.FAILED
        dataset.error = f"Enqueue failed: {type(exc).__name__}"
        for j in jobs:
            j.status = Status.FAILED
        db.commit()
        raise HTTPException(
            status_code=503, detail="Could not queue the upload; please retry"
        )
    logger.info(
        "Enqueued dataset %s as %s shard(s), %s rows total",
        dataset_id, len(shards), total_rows,
    )

    return UploadResponse(
        dataset_id=dataset_id,
        job_id=jobs[0].id,
        status=Status.PENDING,
        message=f"Upload accepted: {total_rows} rows split into {len(shards)} "
                f"shard(s) for parallel processing.",
    )


# NOTE: these are plain `def`, not `async def`. The work inside (file I/O,
# parsing, DB) is blocking, so FastAPI must run it in its threadpool; as `async`
# it would freeze the event loop (and /health, /metrics, websockets) per upload.
@router.post("/csv", response_model=UploadResponse, status_code=202)
def upload_csv(file: UploadFile = File(...), db: Session = Depends(get_db)):
    if not (file.filename or "").lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Expected a .csv file")
    return _save_and_enqueue(file, FileType.CSV, db)


@router.post("/json", response_model=UploadResponse, status_code=202)
def upload_json(file: UploadFile = File(...), db: Session = Depends(get_db)):
    if not (file.filename or "").lower().endswith(".json"):
        raise HTTPException(status_code=400, detail="Expected a .json file")
    return _save_and_enqueue(file, FileType.JSON, db)
