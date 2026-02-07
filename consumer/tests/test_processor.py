from consumer.app.processor import StreamProcessor
from shared.schema import OrderLogEvent


def test_best_updates_and_mid() -> None:
    """
    Проверяет базовый happy-path:
    - Action=1 (bid) → появляется best_bid
    - Action=1 (ask) → появляется best_ask
    - mid_avg считается, когда есть bid+ask
    """
    p = StreamProcessor()
    # добавляем бид
    out = p.on_event(
        OrderLogEvent(
            pos=0,
            DateTime=1,
            OrderID=1,
            Price=100.0,
            Size=10,
            Action=1,
            Side="B",
            DealID=0,
            DealPrice=0.0,
        )
    )
    assert out is not None
    assert out.best_bid == 100.0

    # добавляем аск
    out = p.on_event(
        OrderLogEvent(
            pos=1,
            DateTime=2,
            OrderID=2,
            Price=101.0,
            Size=10,
            Action=1,
            Side="S",
            DealID=0,
            DealPrice=0.0,
        )
    )
    assert out is not None
    assert out.best_ask == 101.0
    assert out.mid_avg is not None


def test_invalid_crossing_suppresses_emit() -> None:
    """
    Проверяет подавление эмита, когда orderbook невалиден (best_bid > best_ask):
    - добавляем bid
    - добавляем ask ниже bid → пересечение → out должен быть None
    """
    p = StreamProcessor()
    p.on_event(
        OrderLogEvent(
            pos=0,
            DateTime=1,
            OrderID=1,
            Price=105.0,
            Size=10,
            Action=1,
            Side="B",
            DealID=0,
            DealPrice=0.0,
        )
    )
    # аск ниже бида => orderbook невалиден, вывод подавляем
    out = p.on_event(
        OrderLogEvent(
            pos=1,
            DateTime=2,
            OrderID=2,
            Price=104.0,
            Size=10,
            Action=1,
            Side="S",
            DealID=0,
            DealPrice=0.0,
        )
    )
    assert out is None


def test_invalid_then_valid_emits_once_restored() -> None:
    """
    Проверяет правило "эмитим один раз при восстановлении валидности":
    - делаем пересечение цен (best_bid > best_ask) → эмит подавлен
    - отменяем ордер, который создавал пересечение → orderbook снова валиден → out не None
    """
    p = StreamProcessor()
    p.on_event(
        OrderLogEvent(
            pos=0,
            DateTime=1,
            OrderID=1,
            Price=105.0,
            Size=10,
            Action=1,
            Side="B",
            DealID=0,
            DealPrice=0.0,
        )
    )
    # создаём пересечение цен
    out = p.on_event(
        OrderLogEvent(
            pos=1,
            DateTime=2,
            OrderID=2,
            Price=104.0,
            Size=10,
            Action=1,
            Side="S",
            DealID=0,
            DealPrice=0.0,
        )
    )
    assert out is None
    # восстанавливаем валидность: отменяем аск (остаётся только бид)
    out = p.on_event(
        OrderLogEvent(
            pos=2,
            DateTime=3,
            OrderID=2,
            Price=104.0,
            Size=0,
            Action=0,
            Side="S",
            DealID=0,
            DealPrice=0.0,
        )
    )
    assert out is not None
    assert out.best_bid == 105.0


def test_partial_fill_keeps_order() -> None:
    """
    Проверяет corner case частичного исполнения:
    - Action=1 добавляет ордер
    - Action=2 уменьшает Size, но не удаляет ордер, если остаток > 0
    """
    p = StreamProcessor()
    p.on_event(
        OrderLogEvent(
            pos=0,
            DateTime=1,
            OrderID=1,
            Price=100.0,
            Size=10,
            Action=1,
            Side="B",
            DealID=0,
            DealPrice=0.0,
        )
    )
    # сделка размер=3 => остаётся 7, лучший бид не меняется, вывод подавляется
    out = p.on_event(
        OrderLogEvent(
            pos=1,
            DateTime=2,
            OrderID=1,
            Price=100.0,
            Size=3,
            Action=2,
            Side="B",
            DealID=1,
            DealPrice=100.0,
        )
    )
    assert out is None
    o = p.book.get(1)
    assert o is not None and o.size == 7


def test_order_trade_reduces_size() -> None:
    """
    Action=1 → ордер добавляется в orderbook
    Action=2 → ордер уменьшается по Size (то есть “обрабатывается сделка”)
    corner case частичного исполнения → ордер остаётся активным с остатком (100 − 70 − 10 = 20)
    """
    p = StreamProcessor()
    p.on_event(
        OrderLogEvent(
            pos=0,
            DateTime=1,
            OrderID=680879,
            Price=128.28,
            Size=100,
            Action=1,
            Side="S",
            DealID=0,
            DealPrice=0.0,
        )
    )
    p.on_event(
        OrderLogEvent(
            pos=1,
            DateTime=2,
            OrderID=680879,
            Price=128.28,
            Size=70,
            Action=2,
            Side="S",
            DealID=1,
            DealPrice=128.28,
        )
    )
    p.on_event(
        OrderLogEvent(
            pos=2,
            DateTime=3,
            OrderID=680879,
            Price=128.28,
            Size=10,
            Action=2,
            Side="S",
            DealID=2,
            DealPrice=128.28,
        )
    )
    o = p.book.get(680879)
    assert o is not None
    assert o.size == 20
