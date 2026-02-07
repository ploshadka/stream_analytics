import json
from typing import Any, Protocol


class ProducerLike(Protocol):
    def produce(
        self,
        topic: str,
        value: bytes | None = None,
        key: bytes | None = None,
        partition: int = -1,
        callback: Any | None = None,
        on_delivery: Any | None = None,
        timestamp: int = 0,
        headers: Any = None,
    ) -> Any: ...

    def poll(self, timeout: float) -> Any: ...


def produce_utf8(p: ProducerLike, topic: str, *, key: str, value: str) -> None:
    """Пишет сообщение в Kafka, кодируя key/value в utf-8."""
    p.produce(topic, key=key.encode("utf-8"), value=value.encode("utf-8"))
    # Обработаем без ожидания всё, что уже готово
    p.poll(0)


def produce_json(p: ProducerLike, topic: str, *, key: str, payload: dict[str, Any]) -> None:
    """Пишет JSON payload в Kafka (utf-8, ensure_ascii=False)."""
    produce_utf8(p, topic, key=key, value=json.dumps(payload, ensure_ascii=False, default=str))
