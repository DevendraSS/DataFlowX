"""Pydantic response/request schemas for the API layer."""
import uuid
from datetime import datetime

from pydantic import BaseModel, ConfigDict

from app.models import FileType, Status


class JobOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    status: Status
    retries: int
    worker_id: str | None
    error: str | None
    created_at: datetime
    started_at: datetime | None
    finished_at: datetime | None


class DatasetOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    filename: str
    file_type: FileType
    status: Status
    row_count: int
    valid_rows: int
    invalid_rows: int
    error: str | None
    created_at: datetime
    updated_at: datetime


class DatasetDetail(DatasetOut):
    jobs: list[JobOut] = []


class UploadResponse(BaseModel):
    dataset_id: uuid.UUID
    job_id: uuid.UUID
    status: Status
    message: str


class ProcessedRecordOut(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: uuid.UUID
    dataset_id: uuid.UUID
    data: dict
    created_at: datetime


class PaginatedRecords(BaseModel):
    total: int
    page: int
    page_size: int
    items: list[ProcessedRecordOut]
