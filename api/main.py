import asyncio

from fastapi import FastAPI
from fastapi.responses import JSONResponse
from starlette.requests import Request

from api.app.routers.health import router as health_router
from api.app.routers.orderlog import router as orderlog_router
from shared.logging import get_logger

logger = get_logger("api")

app = FastAPI()
app.include_router(health_router)
app.include_router(orderlog_router)


@app.exception_handler(Exception)
async def unhandled_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Глобальный обработчик ошибок: логирует трейсбек и возвращает HTTP 500."""

    # Клиент мог закрыть соединение (например, во время онлайн-стрима).
    # Такие отмены не считаем ошибкой приложения.
    if isinstance(exc, asyncio.CancelledError):
        raise exc

    logger.error(
        "unhandled_exception",
        extra={"path": request.url.path, "method": request.method},
        exc_info=True,
    )
    return JSONResponse(status_code=500, content={"detail": "internal error"})
