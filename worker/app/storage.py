"""Locating and removing a dataset's files on the shared upload volume.

Kafka messages are NOT trusted to say where a file lives. A job ticket only
names a dataset (UUID), a shard number and a file type; the path is rebuilt here
and must resolve to a regular file directly inside UPLOAD_DIR. That way a forged
or corrupted message can never make a worker read an arbitrary file, a symlink
target elsewhere, or a URL (pandas would happily fetch http:// / ftp:// paths).
"""
import glob
import logging
import os
import uuid

from app.config import settings

logger = logging.getLogger("dataflowx.storage")

_FILE_TYPES = ("csv", "json")


def parse_uuid(value) -> str:
    """Return the canonical string form of a UUID, or raise ValueError."""
    try:
        return str(uuid.UUID(str(value)))
    except (AttributeError, TypeError, ValueError) as exc:
        raise ValueError(f"not a valid UUID: {value!r}") from exc


def shard_file_path(payload: dict) -> str:
    """Build and validate the on-disk path of the shard a ticket refers to."""
    dataset_id = parse_uuid(payload.get("dataset_id"))

    shard_index = payload.get("shard_index", 0)
    if isinstance(shard_index, bool) or not isinstance(shard_index, int) or shard_index < 0:
        raise ValueError(f"invalid shard_index: {shard_index!r}")

    file_type = payload.get("file_type")
    if file_type not in _FILE_TYPES:
        raise ValueError(f"unsupported file_type: {file_type!r}")

    root = os.path.realpath(settings.upload_dir)
    path = os.path.realpath(
        os.path.join(root, f"{dataset_id}.shard{shard_index}.{file_type}")
    )
    if os.path.dirname(path) != root:
        raise ValueError("shard path escapes the upload directory")
    if not os.path.isfile(path):
        raise FileNotFoundError(f"shard file not found for dataset {dataset_id}")
    return path


def delete_dataset_files(dataset_id: str) -> None:
    """Remove a dataset's source file and shards (call only once it is done)."""
    dataset_id = parse_uuid(dataset_id)
    root = os.path.realpath(settings.upload_dir)
    for path in glob.glob(os.path.join(root, f"{dataset_id}.*")):
        try:
            os.remove(path)
        except OSError as exc:
            logger.warning("Could not remove %s: %s", path, exc)
