"""Ingestion endpoints. The API acts purely as a Producer: it persists the
file + metadata, then hands a job ticket to Kafka and returns immediately."""
import logging
import os
import uuid

from fastapi import APIRouter, Depends, File, HTTPException, UploadFile
from sqlalchemy.orm import Session

from app.config import settings
from app.database import get_db
from app.kafka_producer import publish_job
from app.models import Dataset, FileType, Job, Status
from app.schemas import UploadResponse

logger = logging.getLogger("dataflowx.upload")
router = APIRouter(prefix="/upload", tags=["ingestion"])

# 200 MB safety cap for a single upload
MAX_UPLOAD_BYTES = 200 * 1024 * 1024


def _save_and_enqueue(
    file: UploadFile, file_type: FileType, db: Session
) -> UploadResponse:
    os.makedirs(settings.upload_dir, exist_ok=True)

    dataset_id = uuid.uuid4()
    ext = "csv" if file_type == FileType.CSV else "json"
    safe_name = f"{dataset_id}.{ext}"
    dest_path = os.path.join(settings.upload_dir, safe_name)

    # Stream the upload to disk in chunks so we never load it all into memory.
    written = 0
    with open(dest_path, "wb") as out:
        while chunk := file.file.read(1024 * 1024):
            written += len(chunk)
            if written > MAX_UPLOAD_BYTES:
                out.close()
                os.remove(dest_path)
                raise HTTPException(status_code=413, detail="File too large (max 200MB)")
            out.write(chunk)

    if written == 0:
        os.remove(dest_path)
        raise HTTPException(status_code=400, detail="Uploaded file is empty")

    # 1) Persist metadata
    dataset = Dataset(
        id=dataset_id,
        filename=file.filename or safe_name,
        file_path=dest_path,
        file_type=file_type,
        status=Status.PENDING,
    )
    job = Job(dataset_id=dataset_id, status=Status.PENDING)
    db.add(dataset)
    db.add(job)
    db.commit()
    db.refresh(job)

    # 2) Hand the job ticket to Kafka (the heavy lifting happens in workers)
    publish_job(
        payload={
            "job_id": str(job.id),
            "dataset_id": str(dataset_id),
            "file_path": dest_path,
            "file_type": file_type.value,
        },
        key=str(dataset_id),
    )
    logger.info("Enqueued dataset %s (job %s)", dataset_id, job.id)

    return UploadResponse(
        dataset_id=dataset_id,
        job_id=job.id,
        status=Status.PENDING,
        message="Upload accepted and queued for distributed processing.",
    )


@router.post("/csv", response_model=UploadResponse, status_code=202)
async def upload_csv(file: UploadFile = File(...), db: Session = Depends(get_db)):
    if not (file.filename or "").lower().endswith(".csv"):
        raise HTTPException(status_code=400, detail="Expected a .csv file")
    return _save_and_enqueue(file, FileType.CSV, db)


@router.post("/json", response_model=UploadResponse, status_code=202)
async def upload_json(file: UploadFile = File(...), db: Session = Depends(get_db)):
    if not (file.filename or "").lower().endswith(".json"):
        raise HTTPException(status_code=400, detail="Expected a .json file")
    return _save_and_enqueue(file, FileType.JSON, db)
