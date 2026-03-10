import json
import time
import uuid
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer

from consumer.app.schema_registry import (
    ParsedMessage,
    ParseError,
    Processor,
    create_processor,
    parse_message,
)
from shared.env import get_env
from shared.kafka_produce import produce_json
from shared.logging import get_logger

logger = get_logger("consumer")
tz_logger = get_logger("consumer.tz")


@dataclass
class ConsumerState:
    processors: dict[str, Processor]
    last_pos_by_stream: dict[str, int]
    since_commit: int
    last_commit_at: float
    last_snapshot_at_by_stream: dict[str, float]


@dataclass(frozen=True)
class ConsumerCfg:
    bootstrap: str
    topic: str
    dlq_topic: str
    state_topic: str
    state_snapshot_interval_s: float


def main() -> None:
    """Точка входа consumer: читает Kafka, обновляет метрики и пишет DLQ/снапшоты состояния."""
    cfg = _load_cfg()
    consumer, dlq_producer, state_producer, runtime_state = _init_runtime(cfg)
    logger.info("startup", extra={"topic": cfg.topic})
    try:
        _process_loop(consumer, dlq_producer, state_producer, runtime_state, cfg)
    finally:
        _shutdown(consumer, dlq_producer, state_producer)


def _load_cfg() -> ConsumerCfg:
    """Читает конфиг consumer из переменных окружения."""
    return ConsumerCfg(
        bootstrap=get_env("KAFKA_BOOTSTRAP_SERVERS"),
        topic=get_env("KAFKA_TOPIC", "orderlog"),
        dlq_topic=get_env("KAFKA_DLQ_TOPIC", "orderlog_dlq"),
        state_topic=get_env("KAFKA_STATE_TOPIC", "orderlog_state"),
        state_snapshot_interval_s=float(get_env("STATE_SNAPSHOT_INTERVAL_S", "5.0")),
    )


def _init_runtime(cfg: ConsumerCfg) -> tuple[Consumer, Producer, Producer, ConsumerState]:
    """Создаёт Kafka consumer/producer'ы и in-memory состояние."""
    consumer = _create_consumer(cfg.bootstrap, cfg.topic)
    dlq_producer = _create_producer(cfg.bootstrap)
    state_producer = _create_producer(cfg.bootstrap)
    runtime_state = ConsumerState(
        processors={},
        last_pos_by_stream={},
        since_commit=0,
        last_commit_at=time.monotonic(),
        last_snapshot_at_by_stream={},
    )
    _load_state_snapshots(cfg.bootstrap, cfg.state_topic, runtime_state)
    return consumer, dlq_producer, state_producer, runtime_state


def _process_loop(
    consumer: Consumer,
    dlq_producer: Producer,
    state_producer: Producer,
    runtime_state: ConsumerState,
    cfg: ConsumerCfg,
) -> None:
    """Основной цикл: poll из Kafka, парсинг, обработка, commit и снапшоты."""
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            _commit_offsets_if_ready(consumer, runtime_state)
            continue
        if msg.error():
            logger.error("kafka_error", extra={"error": str(msg.error())})
            continue

        parsed = _try_parse_event(msg)
        if isinstance(parsed, ParseError):
            # Битое сообщение: отправляем в DLQ
            _send_to_dlq(
                dlq_producer,
                cfg.dlq_topic,
                stream=parsed.stream,
                schema=parsed.schema,
                reason=parsed.reason,
                raw=parsed.raw,
                meta={
                    "topic": msg.topic(),
                    "partition": msg.partition(),
                    "offset": msg.offset(),
                    "timestamp": msg.timestamp()[1] if msg.timestamp() else None,
                },
            )
            # Коммитим смещение, чтобы не зациклиться на битом сообщении
            consumer.commit(message=msg, asynchronous=True)
            continue
        _process_valid_message(consumer, state_producer, runtime_state, cfg, msg, parsed)


def _process_valid_message(
    consumer: Consumer,
    state_producer: Producer,
    runtime_state: ConsumerState,
    cfg: ConsumerCfg,
    msg,
    parsed: ParsedMessage,
) -> None:
    """
    Обрабатывает валидное событие:
    обновляет Processor (schema, stream), при наличии EmitLog пишет ТЗ‑лог,
    при необходимости сохраняет снапшот в state_topic.
    """
    key = _state_key(parsed.schema, parsed.stream)
    if _should_skip_pos(runtime_state, key, parsed.pos):
        consumer.commit(message=msg, asynchronous=True)
        return

    processor = _get_processor(runtime_state, parsed.schema, parsed.stream)

    # Если процессор вернул данные для вывода (EmitLog) — пишем их в ТЗ-лог.
    emit = processor.on_event(parsed.event)
    if emit is not None:
        extra = {"stream": parsed.stream, "schema": parsed.schema}
        extra.update(emit.extra)
        tz_logger.info(emit.message, extra=extra)

    _maybe_snapshot(
        state_producer,
        cfg.state_topic,
        runtime_state,
        parsed.schema,
        parsed.stream,
        snapshot_interval_s=cfg.state_snapshot_interval_s,
    )
    _commit_offsets_if_needed(consumer, runtime_state)


def _shutdown(consumer: Consumer, dlq_producer: Producer, state_producer: Producer) -> None:
    """Аккуратно завершает работу: commit, flush, close."""
    try:
        consumer.commit(asynchronous=False)
    except Exception as e:
        logger.error("shutdown_commit_error", extra={"error": str(e)})
    try:
        dlq_producer.flush(5.0)
    except Exception as e:
        logger.error("shutdown_dlq_flush_error", extra={"error": str(e)})
    try:
        state_producer.flush(5.0)
    except Exception as e:
        logger.error("shutdown_state_flush_error", extra={"error": str(e)})
    try:
        consumer.close()
    except Exception as e:
        logger.error("shutdown_close_error", extra={"error": str(e)})


def _create_consumer(bootstrap: str, topic: str) -> Consumer:
    """Создаёт Kafka consumer для основного топика с read_committed."""
    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "consumer",
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
        }
    )
    consumer.subscribe([topic])
    return consumer


def _create_producer(bootstrap: str) -> Producer:
    """Создаёт Kafka producer для DLQ и снапшотов состояния."""
    return Producer({"bootstrap.servers": bootstrap, "acks": "all"})


def _try_parse_event(msg) -> ParsedMessage | ParseError:
    """Пытается распарсить сообщение Kafka в ParsedMessage или возвращает ParseError."""
    out = parse_message(msg.value())
    if isinstance(out, ParseError):
        if out.reason.startswith("malformed_json_or_payload"):
            logger.error("bad_message", extra={"error": out.reason})
        elif out.reason == "unknown_schema":
            logger.error("unknown_schema", extra={"schema": out.schema, "stream": out.stream})
    return out


def _get_processor(state: ConsumerState, schema: str, stream: str) -> Processor:
    """Возвращает Processor для (schema, stream) (создаёт при первом обращении)."""
    key = _state_key(schema, stream)
    processor = state.processors.get(key)
    if processor is None:
        created = create_processor(schema)
        if created is None:
            # Этого не должно происходить: неизвестные схемы отфильтровываются в parse_message().
            logger.error(
                "unexpected_missing_processor",
                extra={"schema": schema, "stream": stream},
            )
            raise RuntimeError("No processor available for schema")
        processor = created
        state.processors[key] = processor
    return processor


def _should_skip_pos(state: ConsumerState, stream: str, pos: int) -> bool:
    """
    Защищает от дублей при рестартах/повторной доставке из Kafka.
    Дедупликация по pos: True если событие уже обработано или старее.
    """
    last_pos = state.last_pos_by_stream.get(stream, -1)
    # Пропускаем – если дубль или старое
    if pos <= last_pos:
        return True
    # Иначе запоминаем pos — это новое событие
    state.last_pos_by_stream[stream] = pos
    return False


def _commit_offsets_if_needed(consumer: Consumer, state: ConsumerState) -> None:
    """Коммитит offsets, когда пора: >=1000 сообщений или >=1 сек с прошлого коммита."""
    state.since_commit += 1
    _commit_offsets_if_ready(consumer, state)


def _commit_offsets_if_ready(consumer: Consumer, state: ConsumerState) -> None:
    """Коммитит накопленные offsets по лимиту сообщений или после короткого idle."""
    if state.since_commit <= 0:
        return

    now = time.monotonic()
    if state.since_commit >= 1000 or (now - state.last_commit_at) >= 1.0:
        consumer.commit(asynchronous=True)
        state.since_commit = 0
        state.last_commit_at = now


def _load_state_snapshots(bootstrap: str, state_topic: str, state: ConsumerState) -> None:
    """
    Загружает последние снапшоты состояния из compacted-топика (по stream),
    чтобы восстановить in-memory orderbook.
    """
    loader = Consumer(
        {
            "bootstrap.servers": bootstrap,
            # Делаем group.id уникальным, чтобы каждый инстанс прочитал все снапшоты
            # (без разделения партиций в группе)
            "group.id": f"consumer-state-loader-{uuid.uuid4().hex}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        }
    )
    try:
        _poll_state_snapshots(loader, state_topic, state)
        if state.last_pos_by_stream:
            logger.info("state_restored", extra={"streams": list(state.last_pos_by_stream.keys())})
    finally:
        loader.close()


def _poll_state_snapshots(loader: Consumer, state_topic: str, state: ConsumerState) -> None:
    """Читает state_topic до EOF и восстанавливает состояние."""
    loader.subscribe([state_topic])
    # После subscribe Kafka назначает этому consumer конкретные партиции (assignment).
    # Мы ждём assignment, чтобы знать, по каким партициям ловить PARTITION_EOF
    # и корректно понять момент, когда снапшоты дочитаны "до конца".
    assign_deadline = time.monotonic() + 5.0
    while time.monotonic() < assign_deadline:
        loader.poll(0.1)
        if loader.assignment():
            break

    remaining = {tp.partition for tp in loader.assignment() if tp.partition is not None}
    deadline = time.monotonic() + 15.0

    # Код (error code) confluent_kafka: событие "дошли до конца партиции"
    partition_eof_code = getattr(KafkaError, "_PARTITION_EOF", None)

    while time.monotonic() < deadline:
        if not remaining:
            return
        msg = loader.poll(0.5)
        if msg is None:
            continue
        err = msg.error()
        if err is not None:
            # Дошли до конца партиции — считаем её завершённой.
            if partition_eof_code is not None and err.code() == partition_eof_code:
                part = msg.partition()
                if part is not None:
                    remaining.discard(part)
            continue
        item = _try_parse_state_snapshot(msg)
        if item is None:
            continue
        key, snap = item
        _restore_state_snapshot(state, key, snap)


def _try_parse_state_snapshot(msg) -> tuple[str, dict] | None:
    """Пытается распарсить снапшот состояния из Kafka сообщения."""
    if msg is None or msg.error():
        return None
    if not msg.key() or not msg.value():
        return None
    key = msg.key().decode("utf-8", errors="replace")
    try:
        snap = json.loads(msg.value().decode("utf-8", errors="replace"))
        if not isinstance(snap, dict):
            return None
    except Exception:
        return None
    return key, snap


def _restore_state_snapshot(state: ConsumerState, key: str, snap: dict) -> None:
    """Восстанавливает снапшот в Processor и обновляет last_pos_by_stream."""
    processor = state.processors.get(key)
    if processor is None:
        schema, stream = _split_state_key(key)
        processor = _get_processor(state, schema, stream)
    last_pos = processor.load_snapshot(snap)
    if last_pos >= 0:
        state.last_pos_by_stream[key] = max(state.last_pos_by_stream.get(key, -1), last_pos)


def _maybe_snapshot(
    state_producer: Producer,
    state_topic: str,
    state: ConsumerState,
    schema: str,
    stream: str,
    *,
    snapshot_interval_s: float,
) -> None:
    """Периодически пишет снапшот состояния в state_topic."""

    # Снапшот не чаще одного раза в snapshot_interval_s на поток
    key = _state_key(schema, stream)
    now = time.monotonic()
    last = state.last_snapshot_at_by_stream.get(key, 0.0)
    if (now - last) < snapshot_interval_s:
        return
    processor = state.processors.get(key)
    if processor is None:
        return
    snap = processor.snapshot()
    try:
        produce_json(state_producer, state_topic, key=key, payload=snap)
        state.last_snapshot_at_by_stream[key] = now
    except Exception as e:
        logger.error(
            "state_snapshot_error", extra={"error": str(e), "stream": stream, "schema": schema}
        )


def _state_key(schema: str, stream: str) -> str:
    return f"{schema}:{stream}"


def _split_state_key(key: str) -> tuple[str, str]:
    if ":" not in key:
        return "orderlog.v1", key
    schema, stream = key.split(":", 1)
    return schema, stream


def _send_to_dlq(
    dlq_producer: Producer,
    dlq_topic: str,
    *,
    stream: str,
    schema: str,
    reason: str,
    raw: str,
    meta: dict[str, Any],
) -> None:
    """Пишет сообщение об ошибке парсинга в DLQ-топик."""
    payload: dict[str, Any] = {
        "stream": stream,
        "schema": schema,
        "reason": reason,
        "raw": raw,
        "meta": meta,
    }
    try:
        produce_json(dlq_producer, dlq_topic, key=stream, payload=payload)
    except Exception as e:
        logger.error("dlq_produce_error", extra={"error": str(e), "stream": stream})


if __name__ == "__main__":
    main()
