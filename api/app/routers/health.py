from fastapi import APIRouter

from api.app.orderlog.state import STREAM_STATE

router = APIRouter()


@router.get("/health")
async def health() -> dict:
    return {
        "status": "ok",
        "active_streams": STREAM_STATE.active_streams,
        "last_event_sent_at": STREAM_STATE.last_event_sent_at,
    }
