import json
import os
import urllib.error
import urllib.request
from typing import cast

import pytest

from consumer.app.processor import StreamProcessor
from shared.schema import OrderLogEvent, parse_event_dict


def _is_api_alive(base_url: str) -> bool:
    try:
        with urllib.request.urlopen(f"{base_url}/health", timeout=3) as r:  # nosec - test-only URL
            status = cast(int, r.status)
            return status == 200
    except (urllib.error.HTTPError, urllib.error.URLError, TimeoutError, ValueError):
        return False


def _pick_api_base_url() -> str:
    # 1) Явно заданный URL (удобно для docker-compose сети: http://api:8000)
    v = (os.getenv("API_BASE_URL") or "").strip().rstrip("/")
    if v and _is_api_alive(v):
        return v

    # 2) Запуск тестов с хоста при проброшенном порте 8000
    host = "http://localhost:8000"
    if _is_api_alive(host):
        return host

    # 3) Запуск тестов внутри docker-compose (контейнеры в одной сети)
    svc = "http://api:8000"
    if _is_api_alive(svc):
        return svc

    raise RuntimeError("API is not reachable on API_BASE_URL/localhost/api:8000")


def _iter_orderlog_ndjson(base_url: str, *, symbol: str, from_pos: int, to_pos: int):
    url = f"{base_url}/orderlog?symbol={symbol}&from={from_pos}&to={to_pos}&format=ndjson"
    with urllib.request.urlopen(url, timeout=10) as r:  # nosec - test-only URL from env
        for raw in r:
            line = raw.strip()
            if not line:
                continue
            yield json.loads(line)


@pytest.mark.integration
def test_gazp_pos_20023_order_680879_remaining_size_matches_events() -> None:
    """
    Минимальный интеграционный тест "на реальных данных":

    - берём события из API (/orderlog) вокруг pos=20023
    - фильтруем только OrderID=680879
    - прогоняем их через StreamProcessor
    - проверяем, что остаток в orderbook соответствует последовательности событий

    Запуск:
      RUN_INTEGRATION=1 docker compose up -d api
      RUN_INTEGRATION=1 docker compose run --rm --no-deps consumer pytest -q -m integration
    """
    if os.getenv("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to enable integration tests")

    try:
        base_url = _pick_api_base_url()
    except Exception as e:
        pytest.skip(f"API is not reachable: {e}")
    symbol = "GAZP"
    target_pos = 20023
    order_id = 680879

    # Берём небольшой "хвост" до и после target_pos.
    # Нужен lookback, чтобы с высокой вероятностью захватить Action=1 (add) для этого OrderID.
    from_pos = max(0, target_pos - 50_000)
    to_pos = target_pos + 200

    processor = StreamProcessor()

    saw_target_pos = False
    saw_trade = False
    saw_add = False
    expected: int | None = None

    for payload in _iter_orderlog_ndjson(base_url, symbol=symbol, from_pos=from_pos, to_pos=to_pos):
        # API добавляет "stream"/"schema", но parse_event_dict игнорирует лишние ключи.
        ev: OrderLogEvent = parse_event_dict(payload)
        if ev.pos == target_pos and ev.OrderID == order_id:
            saw_target_pos = True
        if ev.OrderID != order_id:
            continue

        if ev.Action == 1:
            saw_add = True
            expected = int(ev.Size)
        elif ev.Action == 2:
            saw_trade = True
            if expected is not None:
                expected -= int(ev.Size)
        elif ev.Action == 0:
            expected = 0

        processor.on_event(ev)

    assert saw_target_pos, (
        "Не увидели событие OrderID=680879 ровно на pos=20023 (проверьте данные/API)"
    )
    assert saw_add, "Не увидели Action=1 (add) для OrderID=680879 в выбранном окне"
    assert saw_trade, "Не увидели Action=2 (trade) для OrderID=680879 в выбранном окне"
    assert expected is not None

    o = processor.book.get(order_id)
    if expected <= 0:
        assert o is None
    else:
        assert o is not None
        assert o.size == expected


@pytest.mark.integration
def test_gazp_pos_20023_trade_pair_updates_both_orders() -> None:
    """
    Проверяет "события Action=2 приходят попарно, обновляя каждый ордер отдельно":

    - находим событие OrderID=680879 ровно на pos=20023 и берём его DealID
    - собираем обе стороны сделки (оба Action=2 с этим DealID) в окне событий
    - прогоняем события через StreamProcessor
    - проверяем, что оба OrderID изменили Size (или удалились, если исполнены полностью)
    """
    if os.getenv("RUN_INTEGRATION") != "1":
        pytest.skip("Set RUN_INTEGRATION=1 to enable integration tests")

    try:
        base_url = _pick_api_base_url()
    except Exception as e:
        pytest.skip(f"API is not reachable: {e}")

    symbol = "GAZP"
    target_pos = 20023
    target_order_id = 680879

    from_pos = max(0, target_pos - 200_000)
    to_pos = target_pos + 5_000

    # 1) Считываем окно и находим DealID у целевого события на pos=20023.
    deal_id: int | None = None
    events: list[OrderLogEvent] = []
    for payload in _iter_orderlog_ndjson(base_url, symbol=symbol, from_pos=from_pos, to_pos=to_pos):
        ev: OrderLogEvent = parse_event_dict(payload)
        events.append(ev)
        if ev.pos == target_pos and ev.OrderID == target_order_id and ev.Action == 2:
            deal_id = int(ev.DealID)

    assert deal_id is not None, "Не нашли целевое событие Action=2 для OrderID=680879 на pos=20023"

    # 2) Собираем все события сделки с этим DealID (обычно 2 штуки: две стороны).
    # Тестируем именно поведение "обновляя каждый ордер отдельно": каждый Action=2 уменьшает Size своего OrderID.
    trade_events = [ev for ev in events if ev.Action == 2 and int(ev.DealID) == deal_id]
    assert trade_events, f"Не нашли событий Action=2 для DealID={deal_id}"

    order_ids = {int(ev.OrderID) for ev in trade_events}
    assert target_order_id in order_ids
    assert len(order_ids) >= 2, (
        f"Ожидали минимум 2 OrderID для DealID={deal_id}, получили {sorted(order_ids)}"
    )

    cutoff_pos = max(int(ev.pos) for ev in trade_events)

    processor = StreamProcessor()
    for ev in events:
        if ev.pos > cutoff_pos:
            break

        # Для событий сделки проверяем "до/после" прямо в момент применения.
        if ev.Action == 2 and int(ev.DealID) == deal_id:
            oid = int(ev.OrderID)
            before = processor.book.get(oid)
            assert before is not None, (
                f"OrderID={oid} отсутствует в книге перед Action=2 (DealID={deal_id}). "
                f"Возможно, lookback слишком мал (from={from_pos})."
            )
            before_size = int(before.size)
            trade_size = int(ev.Size)

            processor.on_event(ev)

            after = processor.book.get(oid)
            expected = before_size - trade_size
            if expected <= 0:
                assert after is None, (
                    f"OrderID={oid} должен удалиться (expected={expected}), но остался"
                )
            else:
                assert after is not None, (
                    f"OrderID={oid} должен остаться (expected={expected}), но исчез"
                )
                assert int(after.size) == expected
            continue

        processor.on_event(ev)
