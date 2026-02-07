import json
from dataclasses import dataclass
from typing import Any, Protocol

from consumer.app.processor import StreamProcessor
from shared.schema import OrderLogEvent, parse_event_dict

ORDERLOG_V1 = "orderlog.v1"


@dataclass(frozen=True)
class ParseError:
    stream: str
    schema: str
    reason: str
    raw: str


@dataclass(frozen=True)
class ParsedMessage:
    stream: str
    schema: str
    pos: int
    event: Any


@dataclass(frozen=True)
class EmitLog:
    message: str
    extra: dict[str, Any]


@dataclass(frozen=True)
class Processor(Protocol):
    def on_event(self, event: Any) -> EmitLog | None: ...

    def snapshot(self) -> dict: ...

    def load_snapshot(self, snap: dict) -> int: ...


class SchemaHandler(Protocol):
    schema_id: str

    def parse(self, payload: dict[str, Any], *, raw: str) -> ParsedMessage: ...

    def create_processor(self) -> Processor: ...


class _OrderLogV1Handler:
    schema_id = ORDERLOG_V1

    def parse(self, payload: dict[str, Any], *, raw: str) -> ParsedMessage:
        stream = str(payload.get("stream", "default"))
        ev = parse_event_dict(payload)
        return ParsedMessage(stream=stream, schema=self.schema_id, pos=ev.pos, event=ev)

    def create_processor(self) -> Processor:
        return _OrderLogV1Processor()


class _OrderLogV1Processor(Processor):
    def __init__(self) -> None:
        self._p = StreamProcessor()

    def on_event(self, event: Any) -> EmitLog | None:
        ev = event
        if not isinstance(ev, OrderLogEvent):
            return None
        out = self._p.on_event(ev)
        if out is None:
            return None
        return EmitLog(
            message="best_update",
            extra={
                "best_bid": out.best_bid,
                "best_ask": out.best_ask,
                "mid_avg_60": out.mid_avg,
                "pos": ev.pos,
            },
        )

    def snapshot(self) -> dict:
        return self._p.snapshot()

    def load_snapshot(self, snap: dict) -> int:
        return self._p.load_snapshot(snap)


_HANDLERS: dict[str, SchemaHandler] = {
    # Реестр схем: при необходимости добавляем новые SchemaHandler по ключу schema_id.
    ORDERLOG_V1: _OrderLogV1Handler(),
}


def parse_message(raw_bytes: bytes | None) -> ParsedMessage | ParseError:
    """
    Парсит value Kafka-сообщения в ParsedMessage согласно `schema`.

    Контракт:
    - ожидаем JSON-объект (dict)
    - `stream` (str) используется как идентификатор потока
    - `schema` (str) выбирает обработчик структуры; если `schema` не задана, используется ORDERLOG_V1
    - если `schema` неизвестна, возвращаем ParseError(reason="unknown_schema")
    - если JSON/поля/типы некорректны, возвращаем ParseError(reason="malformed_json_or_payload:...")
    """
    try:
        raw = (raw_bytes or b"").decode("utf-8", errors="replace")
        payload = json.loads(raw)
        if not isinstance(payload, dict):
            raise ValueError("payload is not an object")

        stream = str(payload.get("stream", "default"))
        schema = str(payload.get("schema", "")) or ORDERLOG_V1

        handler = _HANDLERS.get(schema)
        if handler is None:
            return ParseError(stream=stream, schema=schema, reason="unknown_schema", raw=raw)
        return handler.parse(payload, raw=raw)

    except Exception as e:
        raw = (raw_bytes or b"").decode("utf-8", errors="replace")
        return ParseError(
            stream="default",
            schema="",
            reason=f"malformed_json_or_payload:{e}",
            raw=raw,
        )


def create_processor(schema: str) -> Processor | None:
    """
    Создаёт Processor для указанной `schema`.

    Возвращает:
    - Processor, если схема поддерживается реестром (_HANDLERS)
    - None, если схема неизвестна
    """
    handler = _HANDLERS.get(schema)
    if handler is None:
        return None
    return handler.create_processor()
