"""Housekeeping for the shared upload volume.

Upload files are named ``<dataset-uuid>.<ext>`` (source) and
``<dataset-uuid>.shard<N>.<ext>`` (shards). If the API crashes mid-upload, those
files can be left behind with no dataset row pointing at them. This removes
only such orphans, so files that queued or dead-lettered jobs still need are
never touched.
"""
import logging
import os
import re
import time
import uuid

from sqlalchemy import select

from app.config import settings
from app.database import SessionLocal
from app.models import Dataset

logger = logging.getLogger("dataflowx.cleanup")

_UPLOAD_NAME = re.compile(
    r"^(?P<id>[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12})"
    r"\.(?:shard\d+\.)?(?:csv|json)$"
)

# Skip very recent files: an upload in progress has files but no dataset row yet.
GRACE_SECONDS = 3600


def cleanup_orphan_uploads(upload_dir: str | None = None) -> int:
    """Delete upload files whose dataset row does not exist. Returns the count."""
    upload_dir = upload_dir or settings.upload_dir
    if not os.path.isdir(upload_dir):
        return 0

    cutoff = time.time() - GRACE_SECONDS
    candidates: dict[uuid.UUID, list[str]] = {}
    for entry in os.scandir(upload_dir):
        match = _UPLOAD_NAME.match(entry.name)
        if not match or not entry.is_file(follow_symlinks=False):
            continue
        try:
            if entry.stat(follow_symlinks=False).st_mtime >= cutoff:
                continue
        except OSError:
            continue
        candidates.setdefault(uuid.UUID(match["id"]), []).append(entry.path)
    if not candidates:
        return 0

    db = SessionLocal()
    try:
        known = set(
            db.scalars(select(Dataset.id).where(Dataset.id.in_(list(candidates))))
        )
    finally:
        db.close()

    removed = 0
    for dataset_id, paths in candidates.items():
        if dataset_id in known:
            continue
        for path in paths:
            try:
                os.remove(path)
                removed += 1
            except OSError as exc:
                logger.warning("Could not remove orphan %s: %s", path, exc)
    if removed:
        logger.info("Removed %s orphaned upload file(s)", removed)
    return removed
