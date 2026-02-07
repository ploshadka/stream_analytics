import pytest

from kafka_transport.app.kafka_io import KafkaConfig
from kafka_transport.transport_app import _send_events
from shared.env import get_env


def test_env_missing_raises(monkeypatch) -> None:
    """Удаляем переменную окружения и проверяем, что get_env падает без значения и без default."""
    monkeypatch.delenv("TEST_MISSING_ENV_VAR", raising=False)
    with pytest.raises(RuntimeError):
        get_env("TEST_MISSING_ENV_VAR")


def test_send_events_deduplicates() -> None:
    sent: list[str] = []

    class P:
        def produce(self, _topic, key=None, value=None):
            sent.append(value.decode("utf-8"))

        def poll(self, _):
            return None

    p = P()
    cfg = KafkaConfig(bootstrap_servers="x", topic="t")
    max_pos = _send_events(
        producer=p,
        kafka_cfg=cfg,
        events=[
            {"pos": 1, "stream": "GAZP"},
            {"pos": 1, "stream": "GAZP"},
            {"pos": 2, "stream": "GAZP"},
            {"pos": 0, "stream": "GAZP"},
        ],
        max_sent_pos=1,
    )
    # Убедились, что функция вернула новый максимум
    assert max_pos == 2
    # Убедились, что отправили ровно одно событие (только новое, pos=2)
    assert len(sent) == 1
