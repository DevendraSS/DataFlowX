"""The actual data-processing pipeline run by a worker for one dataset."""
import json
import logging
import uuid

import pandas as pd
from psycopg2.extras import execute_values
from sqlalchemy import update

from app.config import settings
from app.database import SessionLocal, engine, _json_default
from app.models import Dataset, Status
from app.redis_client import incr_records, set_progress
from app.transform import records_from_dataframe, transform_dataframe
from app.validation import validate_dataframe

logger = logging.getLogger("dataflowx.processing")

# Single multi-row INSERT per chunk (server-side), rather than building one ORM
# object per row. Dramatically faster for large datasets.
_INSERT_SQL = "INSERT INTO processed_records (id, dataset_id, data) VALUES %s"
_ROW_TEMPLATE = "(%s, %s, %s::jsonb)"


def _load_dataframe(file_path: str, file_type: str) -> pd.DataFrame:
    if file_type == "csv":
        return pd.read_csv(file_path)
    if file_type == "json":
        # convert_dates=False stops pandas from guessing that numeric "*Time*"
        # fields (e.g. epoch-nanosecond KPIs) are dates and turning them into
        # Timestamp objects, which are not JSON-serializable.
        try:
            return pd.read_json(file_path, convert_dates=False)
        except ValueError:
            return pd.read_json(file_path, lines=True, convert_dates=False)
    raise ValueError(f"Unsupported file type: {file_type}")


def process_dataset(payload: dict, worker_id: str) -> int:
    """Validate → transform → persist one dataset. Returns the number of
    valid records written. Raises on failure so the caller's retry/DLQ
    logic can act."""
    dataset_id = payload["dataset_id"]
    file_path = payload["file_path"]
    file_type = payload["file_type"]

    set_progress(dataset_id, status="processing", worker=worker_id, percent=0)

    # 1) Load
    df = _load_dataframe(file_path, file_type)
    total = len(df)
    logger.info("Dataset %s loaded: %s raw rows", dataset_id, total)

    # 2) Validate
    clean_df, valid, invalid = validate_dataframe(df)
    set_progress(dataset_id, percent=10, valid=valid, invalid=invalid)

    # 3) Transform
    clean_df = transform_dataframe(clean_df)
    records = records_from_dataframe(clean_df)

    # 4) Persist in chunks using fast multi-row INSERTs via psycopg2.
    chunk_size = settings.chunk_size
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        # Replace any prior records for idempotent re-processing
        cur.execute(
            "DELETE FROM processed_records WHERE dataset_id = %s", (dataset_id,)
        )
        raw.commit()

        written = 0
        for start in range(0, len(records), chunk_size):
            chunk = records[start:start + chunk_size]
            rows = [
                (
                    str(uuid.uuid4()),
                    dataset_id,
                    json.dumps(r, default=_json_default),
                )
                for r in chunk
            ]
            execute_values(
                cur, _INSERT_SQL, rows, template=_ROW_TEMPLATE, page_size=len(rows)
            )
            raw.commit()
            written += len(chunk)
            incr_records(len(chunk))  # feeds global throughput metrics
            percent = 10 + int(85 * written / max(len(records), 1))
            set_progress(dataset_id, percent=percent, written=written)

        cur.close()
    finally:
        raw.close()

    # 5) Finalize dataset metadata
    db = SessionLocal()
    try:
        db.execute(
            update(Dataset)
            .where(Dataset.id == dataset_id)
            .values(
                status=Status.COMPLETED,
                row_count=total,
                valid_rows=valid,
                invalid_rows=invalid,
                error=None,
            )
        )
        db.commit()
    finally:
        db.close()

    set_progress(dataset_id, status="completed", percent=100)
    logger.info(
        "Dataset %s complete: %s valid / %s invalid rows", dataset_id, valid, invalid
    )
    return valid
