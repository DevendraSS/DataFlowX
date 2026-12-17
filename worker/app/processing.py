"""The data-processing pipeline a worker runs for a single shard of a dataset."""
import json
import logging
import uuid

import pandas as pd
from psycopg2.extras import execute_values

from app.config import settings
from app.database import engine, _json_default
from app.redis_client import (
    incr_records,
    set_progress,
    shard_add_written,
    shard_get_expected,
)
from app.storage import shard_file_path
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


def process_shard(payload: dict, worker_id: str) -> tuple[int, int, int]:
    """Validate → transform → persist ONE shard. Returns (valid, invalid, total)
    for this shard. Raises on failure so the caller's retry/DLQ logic can act.
    Dataset-level completion is coordinated by the caller via Redis."""
    dataset_id = payload["dataset_id"]
    # The path is derived and validated here, never taken from the message.
    shard_path = shard_file_path(payload)
    file_type = payload["file_type"]
    shard_index = payload.get("shard_index", 0)

    # 1) Load shard
    df = _load_dataframe(shard_path, file_type)
    total = len(df)
    logger.info(
        "Dataset %s shard %s loaded: %s raw rows", dataset_id, shard_index, total
    )

    # 2) Validate  3) Transform
    clean_df, valid, invalid = validate_dataframe(df)
    clean_df = transform_dataframe(clean_df)
    records = records_from_dataframe(clean_df)

    # 4) Persist in chunks using fast multi-row INSERTs. No dataset-wide delete:
    # shards append independently and must not clobber each other's rows.
    chunk_size = settings.chunk_size
    expected = shard_get_expected(dataset_id) or 1
    raw = engine.raw_connection()
    try:
        cur = raw.cursor()
        for start in range(0, len(records), chunk_size):
            chunk = records[start:start + chunk_size]
            rows = [
                (str(uuid.uuid4()), dataset_id, json.dumps(r, default=_json_default))
                for r in chunk
            ]
            execute_values(
                cur, _INSERT_SQL, rows, template=_ROW_TEMPLATE, page_size=len(rows)
            )
            raw.commit()
            incr_records(len(chunk))                    # global throughput metric
            done = shard_add_written(dataset_id, len(chunk))  # aggregate progress
            set_progress(
                dataset_id,
                status="processing",
                percent=min(99, int(100 * done / expected)),
                written=done,
            )
        cur.close()
    finally:
        raw.close()

    logger.info(
        "Dataset %s shard %s done: %s valid / %s invalid",
        dataset_id, shard_index, valid, invalid,
    )
    return valid, invalid, total
