"""Search / Analytics API over processed records.

Supports pagination, optional dataset scoping, a JSONB key/value filter,
sorting by a JSON field, and naive full-text search across the record."""
import uuid

from fastapi import APIRouter, Depends, Query
from sqlalchemy import Float, Text, case, cast, func, select
from sqlalchemy.orm import Session

from app.database import get_db
from app.models import ProcessedRecord
from app.schemas import PaginatedRecords

router = APIRouter(prefix="/search", tags=["search"])


@router.get("", response_model=PaginatedRecords)
def search_records(
    dataset_id: uuid.UUID | None = Query(None, description="Scope to one dataset"),
    q: str | None = Query(None, description="Full-text search across the record"),
    filter_key: str | None = Query(None, description="JSON key to filter on"),
    filter_value: str | None = Query(None, description="Exact value for filter_key"),
    sort_by: str | None = Query(None, description="JSON key to sort by"),
    sort_desc: bool = Query(False),
    numeric_sort: bool = Query(
        False, description="Sort sort_by as a number instead of text"
    ),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=200),
    db: Session = Depends(get_db),
):
    conditions = []
    if dataset_id is not None:
        conditions.append(ProcessedRecord.dataset_id == dataset_id)
    if filter_key and filter_value is not None:
        # JSONB ->> extracts the value as text for an exact match
        conditions.append(ProcessedRecord.data[filter_key].astext == filter_value)
    if q:
        # Cast the whole JSONB doc to text and do a case-insensitive contains
        conditions.append(cast(ProcessedRecord.data, Text).ilike(f"%{q}%"))

    base = select(ProcessedRecord)
    for cond in conditions:
        base = base.where(cond)

    total = db.scalar(
        select(func.count()).select_from(base.subquery())
    ) or 0

    if sort_by:
        col_text = ProcessedRecord.data[sort_by].astext
        if numeric_sort:
            # Cast to float only for values that look numeric; others sort as NULL,
            # so we never crash on mixed/non-numeric columns.
            order_col = case(
                (
                    col_text.op("~")(r"^-?[0-9]+(\.[0-9]+)?$"),
                    cast(col_text, Float),
                ),
                else_=None,
            )
        else:
            order_col = col_text
        base = base.order_by(order_col.desc() if sort_desc else order_col.asc())
    else:
        base = base.order_by(ProcessedRecord.created_at.desc())

    base = base.limit(page_size).offset((page - 1) * page_size)
    items = db.scalars(base).all()

    return PaginatedRecords(
        total=total, page=page, page_size=page_size, items=items
    )
