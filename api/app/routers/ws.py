"""WebSocket endpoints streaming live data to the React dashboard.

  /ws/stats                  aggregate platform stats, pushed every 2s
  /ws/progress/{dataset_id}  one dataset's live progress, pushed every 1s
"""
import asyncio
import logging

from fastapi import APIRouter, WebSocket, WebSocketDisconnect

from app.database import SessionLocal
from app.redis_client import get_progress
from app.stats import gather_stats

logger = logging.getLogger("dataflowx.ws")
router = APIRouter(tags=["monitoring"])


@router.websocket("/ws/stats")
async def ws_stats(websocket: WebSocket):
    await websocket.accept()
    try:
        while True:
            # Fresh session each tick; gather_stats is a cheap read.
            db = SessionLocal()
            try:
                payload = gather_stats(db)
            finally:
                db.close()
            await websocket.send_json(payload)
            await asyncio.sleep(2)
    except WebSocketDisconnect:
        logger.info("stats websocket disconnected")
    except Exception as exc:  # noqa: BLE001
        logger.warning("stats websocket error: %s", exc)


@router.websocket("/ws/progress/{dataset_id}")
async def ws_progress(websocket: WebSocket, dataset_id: str):
    await websocket.accept()
    try:
        while True:
            progress = get_progress(dataset_id)
            await websocket.send_json({"dataset_id": dataset_id, **progress})
            await asyncio.sleep(1)
    except WebSocketDisconnect:
        logger.info("progress websocket disconnected for %s", dataset_id)
    except Exception as exc:  # noqa: BLE001
        logger.warning("progress websocket error: %s", exc)
