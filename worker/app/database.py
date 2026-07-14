"""Database engine, session factory, and declarative base (worker side)."""
import json

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, sessionmaker

from app.config import settings


def _json_default(obj):
    """Make exotic values (pandas Timestamp, numpy scalars, etc.) JSON-safe
    so JSONB inserts never crash on an unusual type."""
    if hasattr(obj, "isoformat"):      # datetime / pandas Timestamp
        return obj.isoformat()
    if hasattr(obj, "item"):           # numpy int64 / float64 / bool_
        return obj.item()
    return str(obj)


def _json_serializer(value) -> str:
    return json.dumps(value, default=_json_default)


engine = create_engine(
    settings.database_url,
    pool_pre_ping=True,
    future=True,
    json_serializer=_json_serializer,
)

SessionLocal = sessionmaker(bind=engine, autoflush=False, autocommit=False, future=True)


class Base(DeclarativeBase):
    """Declarative base shared by all ORM models."""
