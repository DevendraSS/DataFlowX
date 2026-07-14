"""Read endpoints for datasets, jobs, and live progress."""
import uuid

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import select
from sqlalchemy.orm import Session, selectinload

from app.database import get_db
from app.models import Dataset
from app.redis_client import get_progress
from app.schemas import DatasetDetail, DatasetOut

router = APIRouter(prefix="/datasets", tags=["datasets"])


@router.get("", response_model=list[DatasetOut])
def list_datasets(
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    db: Session = Depends(get_db),
):
    stmt = (
        select(Dataset)
        .order_by(Dataset.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    return db.scalars(stmt).all()


@router.get("/{dataset_id}", response_model=DatasetDetail)
def get_dataset(dataset_id: uuid.UUID, db: Session = Depends(get_db)):
    stmt = (
        select(Dataset)
        .where(Dataset.id == dataset_id)
        .options(selectinload(Dataset.jobs))
    )
    dataset = db.scalars(stmt).first()
    if dataset is None:
        raise HTTPException(status_code=404, detail="Dataset not found")
    return dataset


@router.get("/{dataset_id}/progress")
def dataset_progress(dataset_id: uuid.UUID):
    """Live progress a worker publishes to Redis while processing."""
    progress = get_progress(str(dataset_id))
    if not progress:
        return {"dataset_id": str(dataset_id), "status": "no live progress yet"}
    return {"dataset_id": str(dataset_id), **progress}
