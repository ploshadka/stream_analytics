import time
from dataclasses import dataclass
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer

from shared.kafka_produce import produce_json, produce_utf8
from shared.logging import get_logger

logger = get_logger("kafka_transport.kafka_io")


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str
    topic: str
    progress_topic: str = "orderlog_progress"


def create_producer(cfg: KafkaConfig, transactional_id: str) -> Producer:
    """
    Фабрика продьюсера с включёнными idempotence и Kafka transactions.

    Атомарность "события + прогресс" достигается, когда этим же продьюсером
    в рамках одной транзакции пишем события в `cfg.topic` и прогресс в
    `cfg.progress_topic`, затем делаем commit/abort.
    """
    return Producer(
        {
            "bootstrap.servers": cfg.bootstrap_servers,
            "enable.idempotence": True,
            "transactional.id": transactional_id,
            "acks": "all",
            "retries": 1000000,
            "max.in.flight.requests.per.connection": 5,
            # Для транзакций таймаут сообщения должен быть <= таймауту транзакции.
            "transaction.timeout.ms": 120000,
            "message.timeout.ms": 120000,
        }
    )


def read_progress(cfg: KafkaConfig, stream: str, timeout_s: float = 5.0) -> int:
    """
    Читает прогресс из compacted-топика (key=stream, value=last_pos).
    Возвращает last_pos или -1, если прогресса ещё нет.
    """
    c = Consumer(
        {
            "bootstrap.servers": cfg.bootstrap_servers,
            "group.id": "kafka-transport-progress-reader",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            # Прогресс пишется транзакционно: читаем только зафиксированные транзакции,
            # чтобы не увидеть записи из aborted-транзакций.
            "isolation.level": "read_committed",
        }
    )
    try:
        c.subscribe([cfg.progress_topic])
        return _poll_progress_until_eof(c, stream, timeout_s)
    finally:
        c.close()


def _poll_progress_until_eof(c: Consumer, stream: str, timeout_s: float) -> int:
    """
    Читает progress-топик до EOF по всем назначенным партициям и возвращает last_pos.
    timeout_s — защитный лимит ожидания (чтобы не зависнуть при проблемах Kafka).
    """
    last_pos = -1
    partition_eof_code = getattr(KafkaError, "_PARTITION_EOF", None)

    # После subscribe Kafka назначает этому consumer конкретные партиции (assignment).
    # Мы ждём assignment, чтобы корректно понять момент, когда прогресс дочитан "до конца".
    assign_deadline = time.monotonic() + min(5.0, max(timeout_s, 0.1))
    while time.monotonic() < assign_deadline:
        c.poll(0.1)
        if c.assignment():
            break

    remaining = {tp.partition for tp in c.assignment() if tp.partition is not None}
    if not remaining:
        return last_pos

    # Дочитываем progress-топик до PARTITION_EOF по всем назначенным партициям (или до таймаута).
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        if not remaining:
            return last_pos

        msg = c.poll(0.5)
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
            logger.error("progress_read_error", extra={"error": str(err)})
            continue

        # Читаем key и фильтруем записи по нужному stream.
        key = msg.key()
        k = key.decode("utf-8") if key else ""
        if k != stream:
            continue

        try:
            # Читаем value. Если value отсутствует (None) – это служебная запись, пропускаем.
            # Иначе value содержит позицию, парсим её в int (приходит как bytes, например b'99999').
            value = msg.value()
            if value is None:
                continue
            last_pos = int(value.decode("utf-8"))
        except Exception:
            continue

    return last_pos


def write_progress(p: Producer, cfg: KafkaConfig, *, stream: str, last_pos: int) -> None:
    """Пишет прогресс чтения/обработки в cfg.progress_topic."""
    produce_utf8(p, cfg.progress_topic, key=stream, value=str(last_pos))


def produce_event(p: Producer, cfg: KafkaConfig, *, stream: str, event: dict[str, Any]) -> None:
    """Пишет событие ордерлога в cfg.topic (key=stream)."""
    produce_json(p, cfg.topic, key=stream, payload=event)
