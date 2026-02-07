import asyncio
import json
from collections.abc import AsyncIterator, Iterator

from fastapi import APIRouter, HTTPException, Query
from starlette.responses import StreamingResponse

from api.app.orderlog.reader import OrderLogData, available_symbols, load_orderlog_from_env
from api.app.orderlog.state import STREAM_STATE
from shared.schema import from_np_record

router = APIRouter()

SCHEMA_ID = "orderlog.v1"


@router.get("/symbols")
async def symbols() -> dict[str, list[str]]:
    """
    Возвращает список доступных символов (потоков) для discovery в kafka_transport.
    Добавлено, чтобы kafka-transport мог автоматически получать список symbol без ручной настройки.
    """
    return {"symbols": sorted(available_symbols())}


@router.get("/orderlog", response_model=None)
async def orderlog(
    symbol: str | None = Query(None),
    from_pos: int = Query(0, alias="from"),
    to_pos: int | None = Query(None, alias="to"),
    format: str = Query("ndjson"),
) -> list[dict] | StreamingResponse:
    """
    Возвращает записи ордерлога в формате NDJSON (по умолчанию) или JSON.
    NDJSON предпочтительнее, потому что стримится и не собирает весь ответ в память.
    """
    symbol = _require_symbol(symbol)
    data, from_pos, to_pos = _load_and_clamp(symbol, from_pos, to_pos)
    return _build_orderlog_response(format, data, symbol, from_pos, to_pos)


@router.get("/online")
async def online(
    symbol: str | None = Query(None),
    from_pos: int = Query(0, alias="from"),
    keepalive: bool = Query(True),
) -> StreamingResponse:
    """Стримит события ордерлога в онлайн-режиме, не закрывая соединение."""
    if not symbol:
        raise HTTPException(status_code=400, detail="symbol is required")
    if symbol not in available_symbols():
        raise HTTPException(status_code=404, detail="unknown symbol")

    iterator: AsyncIterator[bytes] | Iterator[bytes]
    if keepalive:
        iterator = _async_iter_online(symbol, from_pos)
    else:
        iterator = _iter_online(symbol, from_pos)

    return StreamingResponse(
        iterator,
        media_type="text/plain; charset=utf-8",
        headers={"Cache-Control": "no-cache"},
    )


def _clamp_range(*, total: int, from_pos: int, to_pos: int) -> tuple[int, int]:
    """Ограничивает диапазон [from_pos, to_pos] границами [0, total]."""
    if from_pos < 0:
        from_pos = 0
    if to_pos > total:
        to_pos = total
    if to_pos < from_pos:
        to_pos = from_pos
    return from_pos, to_pos


def _require_symbol(symbol: str | None) -> str:
    """Проверяет `symbol` и возвращает его или кидает HTTPException."""
    if not symbol:
        raise HTTPException(status_code=400, detail="symbol is required")
    if symbol not in available_symbols():
        raise HTTPException(status_code=404, detail="unknown symbol")
    return symbol


def _load_and_clamp(
    symbol: str,
    from_pos: int,
    to_pos: int | None,
) -> tuple[OrderLogData, int, int]:
    """Загружает данные и приводит from/to к корректным границам."""
    data = load_orderlog_from_env(symbol)
    if to_pos is None:
        to_pos = data.size
    from_pos, to_pos = _clamp_range(total=data.size, from_pos=from_pos, to_pos=to_pos)
    return data, from_pos, to_pos


def _build_orderlog_response(
    format: str,
    data: OrderLogData,
    symbol: str,
    from_pos: int,
    to_pos: int,
) -> list[dict] | StreamingResponse:
    """Собирает ответ /orderlog в зависимости от формата (ndjson/json)."""
    if format == "ndjson":
        iterator = _iter_orderlog_ndjson(data, symbol, from_pos, to_pos)
        return StreamingResponse(
            iterator,
            media_type="text/plain; charset=utf-8",
        )
    if format != "json":
        raise HTTPException(status_code=400, detail="unknown format")
    return _build_orderlog_json(data, symbol, from_pos, to_pos)


def _build_orderlog_json(
    data: OrderLogData,
    symbol: str,
    from_pos: int,
    to_pos: int,
) -> list[dict]:
    """Собирает JSON-массив событий (менее эффективно по памяти, чем NDJSON)."""
    out: list[dict] = []
    for i in range(from_pos, to_pos):
        event_item = from_np_record(i, data.records[i]).to_dict()
        event_item["stream"] = symbol
        event_item["schema"] = SCHEMA_ID
        out.append(event_item)
    return out


def _iter_orderlog_ndjson(
    data: OrderLogData,
    symbol: str,
    from_pos: int,
    to_pos: int,
) -> Iterator[bytes]:
    """Генерирует NDJSON-стрим для диапазона [from_pos, to_pos)."""
    for i in range(from_pos, to_pos):
        event = from_np_record(i, data.records[i]).to_dict()
        event["stream"] = symbol
        event["schema"] = SCHEMA_ID
        yield (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")


async def _async_iter_online(symbol: str, start_pos: int) -> AsyncIterator[bytes]:
    """
    Онлайн-стрим: соединение не закрываем.
    В датасете нет новых событий, поэтому после конца данных шлём keep-alive перевод строки.
    """
    data = load_orderlog_from_env(symbol)
    start_pos, end_pos = _clamp_range(total=data.size, from_pos=start_pos, to_pos=data.size)

    STREAM_STATE.active_streams += 1
    try:
        for i in range(start_pos, end_pos):
            event = from_np_record(i, data.records[i]).to_dict()
            event["stream"] = symbol
            event["schema"] = SCHEMA_ID
            STREAM_STATE.mark_sent(symbol)
            yield (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")

        # Держим соединение открытым бесконечно.
        while True:
            await asyncio.sleep(5)
            yield b"\n"
    finally:
        STREAM_STATE.active_streams -= 1


def _iter_online(symbol: str, start_pos: int) -> Iterator[bytes]:
    """Онлайн-стрим без keep-alive: отдаём все доступные события и завершаемся."""
    data = load_orderlog_from_env(symbol)
    start_pos, end_pos = _clamp_range(total=data.size, from_pos=start_pos, to_pos=data.size)

    STREAM_STATE.active_streams += 1
    try:
        for i in range(start_pos, end_pos):
            event = from_np_record(i, data.records[i]).to_dict()
            event["stream"] = symbol
            event["schema"] = SCHEMA_ID
            STREAM_STATE.mark_sent(symbol)
            yield (json.dumps(event, ensure_ascii=False) + "\n").encode("utf-8")
    finally:
        STREAM_STATE.active_streams -= 1
