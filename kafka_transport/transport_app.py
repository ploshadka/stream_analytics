import os
import socket
import time
from collections.abc import Iterable
from dataclasses import dataclass
from threading import Thread
from typing import Any

import httpx

from kafka_transport.app.api_client import (
    ApiConfig,
    fetch_symbols,
    iter_online_events,
    iter_orderlog_batch,
)
from kafka_transport.app.kafka_io import (
    KafkaConfig,
    create_producer,
    produce_event,
    read_progress,
    write_progress,
)
from shared.env import get_env
from shared.logging import get_logger

logger = get_logger("kafka_transport")


@dataclass(frozen=True)
class StreamRunConfig:
    symbol: str
    batch_size: int


def main() -> None:
    """Запускает kafka-transport: получает список символов и стартует по потоку на каждый."""
    api_cfg = ApiConfig(base_url=get_env("API_BASE_URL"))
    kafka_cfg = KafkaConfig(
        bootstrap_servers=get_env("KAFKA_BOOTSTRAP_SERVERS"),
        topic=get_env("KAFKA_TOPIC", "orderlog"),
    )
    batch_size = int(os.getenv("BATCH_SIZE", "100000"))
    only_symbol = os.getenv("SYMBOL")  # опциональный фильтр для локального запуска
    instance_id = os.getenv("TRANSPORT_INSTANCE_ID") or socket.gethostname()

    # Поддержка нескольких символов: отдельный поток на каждый symbol.
    symbols = _wait_for_symbols(api_cfg)
    if only_symbol:
        symbols = [s for s in symbols if s == only_symbol]
    if not symbols:
        logger.error("no_symbols_found", extra={"only_symbol": only_symbol})
        return

    logger.info("startup", extra={"symbols": symbols, "batch_size": batch_size})

    threads: list[Thread] = []
    for sym in symbols:
        run_cfg = StreamRunConfig(sym, batch_size)
        # Создаём поток для symbol и запускаем _run_one_stream
        t = Thread(
            target=_run_one_stream,
            args=(api_cfg, kafka_cfg, run_cfg),
            kwargs={"instance_id": instance_id},
            daemon=True,
        )
        t.start()
        threads.append(t)

    # Держим главный поток живым, пока работают потоки
    for t in threads:
        t.join()


def _wait_for_symbols(api_cfg: ApiConfig) -> list[str]:
    """Ждём, пока API начнёт возвращать непустой список символов."""
    retry_delay_s = 1.0
    while True:
        try:
            with httpx.Client() as client:
                symbols = fetch_symbols(client, api_cfg)
            if symbols:
                return symbols
            raise RuntimeError("empty symbols list")
        except Exception as e:
            logger.error(
                "symbols_discovery_error",
                extra={"error": str(e), "sleep_s": retry_delay_s},
                exc_info=True,
            )
            # API может быть ещё не готов во время старта,
            # поэтому пробуем снова с увеличением паузы
            time.sleep(retry_delay_s)
            retry_delay_s = min(retry_delay_s * 2.0, 15.0)


def _run_one_stream(
    api_cfg: ApiConfig,
    kafka_cfg: KafkaConfig,
    run_cfg: StreamRunConfig,
    *,
    instance_id: str,
) -> None:
    """Качает поток одного символа из API и пишет в Kafka."""

    symbol = run_cfg.symbol
    batch_size = run_cfg.batch_size

    # Коммитим пачками: меньше нагрузки на Kafka, а при рестарте можем переотправить часть событий.
    tx_batch_size = int(os.getenv("TX_BATCH_SIZE", "500"))

    # Даже если событий мало, раз в 200 мс закрываем транзакцию и фиксируем прогресс,
    # чтобы не держать её открытой слишком долго.
    tx_batch_interval_s = float(os.getenv("TX_BATCH_INTERVAL_MS", "200")) / 1000.0

    # Базовый backoff при сетевых/HTTP ошибках /online.
    # Стартуем с 1 секунды, дальше растёт до 30 секунд, чтобы не DDOS-ить API при проблемах.
    retry_delay_s = 1.0

    while True:
        producer = None
        try:
            producer = _create_stream_producer(kafka_cfg, instance_id, symbol)
            last_pos = read_progress(kafka_cfg, symbol)

            logger.info(
                "stream_startup",
                extra={"symbol": symbol, "last_pos": last_pos, "batch_size": batch_size},
            )

            # Сначала догоняем поток
            max_sent_pos, online_from = _catch_up_batch(
                producer,
                api_cfg,
                kafka_cfg,
                symbol=symbol,
                last_pos=last_pos,
                batch_size=batch_size,
            )

            # Догоняющий этап (REST batch) закончился, и поток переключается на онлайн‑стрим.
            logger.info(
                "switch_to_online",
                extra={"symbol": symbol, "from_pos": online_from, "max_sent_pos": max_sent_pos},
            )

            # Читаем онлайн‑поток из REST и пишем в Kafka
            _run_online_loop(
                producer,
                api_cfg,
                kafka_cfg,
                symbol=symbol,
                online_from=online_from,
                max_sent_pos=max_sent_pos,
                tx_batch_size=tx_batch_size,
                tx_batch_interval_s=tx_batch_interval_s,
            )

            # Ожидается, что _run_online_loop работает бесконечно.
            # Если он вернулся — перезапускаем стрим.
            retry_delay_s = 1.0

        except Exception as e:
            logger.error(
                "stream_worker_error",
                extra={"symbol": symbol, "error": str(e), "sleep_s": retry_delay_s},
                exc_info=True,
            )
            time.sleep(retry_delay_s)
            retry_delay_s = min(retry_delay_s * 2.0, 30.0)

        finally:
            if producer is not None:
                try:
                    # Пытаемся сбросить буфер продьюсера перед рестартом.
                    producer.flush(5.0)
                except Exception:
                    pass


def _send_events(
    *,
    producer,
    kafka_cfg: KafkaConfig,
    events: Iterable[dict[str, Any]],
    max_sent_pos: int,
) -> int:
    """Пишет события в Kafka, пропуская дубли по позиции; возвращает обновлённый max_sent_pos."""
    for ev in events:
        pos = int(ev.get("pos", -1))
        # В Kafka отправляем только новые события: pos > max_sent_pos.
        if pos <= max_sent_pos:
            continue

        stream = str(ev.get("stream", "default"))
        produce_event(
            producer,
            kafka_cfg,
            stream=stream,
            event=ev,
        )
        max_sent_pos = pos
    return max_sent_pos


def _create_stream_producer(kafka_cfg: KafkaConfig, instance_id: str, symbol: str):
    """Создаёт Kafka продьюсер для одного потока (symbol), чтобы писать события атомарно."""
    producer = create_producer(kafka_cfg, f"kafka-transport-{instance_id}-{symbol}")
    producer.init_transactions()
    return producer


def _catch_up_batch(
    producer,
    api_cfg: ApiConfig,
    kafka_cfg: KafkaConfig,
    *,
    symbol: str,
    last_pos: int,
    batch_size: int,
) -> tuple[int, int]:
    """Читает batch из REST, пишет в Kafka и возвращает (max_sent_pos, online_from)."""

    # REST читаем, начиная с last_pos (включая последнюю отправленную позицию).
    # Дубли отфильтруются в _send_events(): отправляем только события с pos > last_pos.
    batch_from = last_pos if last_pos >= 0 else 0
    batch_to = batch_from + batch_size

    max_sent_pos = last_pos
    producer.begin_transaction()
    try:
        with httpx.Client() as client:
            batch = iter_orderlog_batch(
                client, api_cfg, symbol=symbol, from_pos=batch_from, to_pos=batch_to
            )
            max_sent_pos = _send_events(
                producer=producer, kafka_cfg=kafka_cfg, events=batch, max_sent_pos=max_sent_pos
            )
        if max_sent_pos >= 0:
            write_progress(producer, kafka_cfg, stream=symbol, last_pos=max_sent_pos)
        producer.commit_transaction()
    except Exception:
        producer.abort_transaction()
        raise

    online_from = batch_to
    return max_sent_pos, online_from


def _commit_tx_batch(
    producer,
    kafka_cfg: KafkaConfig,
    *,
    symbol: str,
    events: list[dict[str, Any]],
    max_sent_pos: int,
    online_from: int,
) -> tuple[int, int]:
    """Пишет batch в Kafka транзакцией и обновляет прогресс."""

    producer.begin_transaction()

    try:
        max_sent_pos = _send_events(
            producer=producer,
            kafka_cfg=kafka_cfg,
            events=events,
            max_sent_pos=max_sent_pos,
        )
        if max_sent_pos >= 0:
            write_progress(producer, kafka_cfg, stream=symbol, last_pos=max_sent_pos)
            # Позиция, с которой начинаем читать /online
            online_from = max(online_from, max_sent_pos + 1)
        producer.commit_transaction()
        return max_sent_pos, online_from

    except Exception:
        producer.abort_transaction()
        raise


def _run_online_loop(
    producer,
    api_cfg: ApiConfig,
    kafka_cfg: KafkaConfig,
    *,
    symbol: str,
    online_from: int,
    max_sent_pos: int,
    tx_batch_size: int,
    tx_batch_interval_s: float,
) -> None:
    """Читает /online бесконечно и пишет события в Kafka транзакционными батчами."""

    tx_events: list[dict[str, Any]] = []
    last_tx_at = time.monotonic()
    retry_delay_s = 1.0

    while True:
        try:
            # Копим и периодически коммитим во время чтения
            tx_events, last_tx_at, max_sent_pos, online_from = _collect_online_events(
                producer,
                api_cfg,
                kafka_cfg,
                symbol=symbol,
                online_from=online_from,
                max_sent_pos=max_sent_pos,
                tx_batch_size=tx_batch_size,
                tx_batch_interval_s=tx_batch_interval_s,
                tx_events=tx_events,
                last_tx_at=last_tx_at,
            )

            # Дополнительно коммитим остаток накопленных событий один раз перед переподключением
            # (если чтение онлайн-стрима закончилось или оборвалось).
            tx_events, last_tx_at, max_sent_pos, online_from = _flush_leftover_before_reconnect(
                producer,
                kafka_cfg,
                symbol=symbol,
                online_from=online_from,
                max_sent_pos=max_sent_pos,
                tx_events=tx_events,
                last_tx_at=last_tx_at,
            )

            raise httpx.RemoteProtocolError("online stream ended")
        except (httpx.HTTPError, OSError) as e:
            logger.error(
                "online_stream_error",
                extra={
                    "symbol": symbol,
                    "error": str(e),
                    "from_pos": online_from,
                    "max_sent_pos": max_sent_pos,
                },
            )
            sleep_s = retry_delay_s
            retry_delay_s = min(retry_delay_s * 2.0, 30.0)
            # Блокируем текущий поток только когда онлайн-стрим недоступен.
            # Такая пауза снижает нагрузку от переподключений и даёт системе восстановиться.
            time.sleep(sleep_s)


def _collect_online_events(
    producer,
    api_cfg: ApiConfig,
    kafka_cfg: KafkaConfig,
    *,
    symbol: str,
    online_from: int,
    max_sent_pos: int,
    tx_batch_size: int,
    tx_batch_interval_s: float,
    tx_events: list[dict[str, Any]],
    last_tx_at: float,
) -> tuple[list[dict[str, Any]], float, int, int]:
    """Читает /online, копит события и коммитит в Kafka по лимитам размера/времени."""

    with httpx.Client() as client:
        for ev in iter_online_events(client, api_cfg, symbol=symbol, from_pos=online_from):
            now = time.monotonic()
            if ev.get("_heartbeat") is True:
                # Новых данных нет. Если уже накопили события,
                # то раз в N секунд всё равно коммитим транзакцию,
                # чтобы не держать её открытой слишком долго.
                if tx_events and (now - last_tx_at) >= tx_batch_interval_s:
                    max_sent_pos, online_from = _commit_tx_batch(
                        producer,
                        kafka_cfg,
                        symbol=symbol,
                        events=tx_events,
                        max_sent_pos=max_sent_pos,
                        online_from=online_from,
                    )
                    # Сброс накопленного буфера
                    tx_events = []
                    last_tx_at = now
                continue

            tx_events.append(ev)

            # Копим, пока не достигнут лимит по размеру или времени, иначе читаем дальше
            reached_size = len(tx_events) >= tx_batch_size
            reached_time = (now - last_tx_at) >= tx_batch_interval_s
            if not (reached_size or reached_time):
                continue

            # Если уже накопили события и прошло достаточно времени – коммитим текущую пачку.
            max_sent_pos, online_from = _commit_tx_batch(
                producer,
                kafka_cfg,
                symbol=symbol,
                events=tx_events,
                max_sent_pos=max_sent_pos,
                online_from=online_from,
            )
            tx_events = []
            last_tx_at = now
    return tx_events, last_tx_at, max_sent_pos, online_from


def _flush_leftover_before_reconnect(
    producer,
    kafka_cfg: KafkaConfig,
    *,
    symbol: str,
    online_from: int,
    max_sent_pos: int,
    tx_events: list[dict[str, Any]],
    last_tx_at: float,
) -> tuple[list[dict[str, Any]], float, int, int]:
    """Коммитит накопленные события перед переподключением к /online."""

    if not tx_events:
        return tx_events, last_tx_at, max_sent_pos, online_from

    max_sent_pos, online_from = _commit_tx_batch(
        producer,
        kafka_cfg,
        symbol=symbol,
        events=tx_events,
        max_sent_pos=max_sent_pos,
        online_from=online_from,
    )
    return [], time.monotonic(), max_sent_pos, online_from


if __name__ == "__main__":
    main()
