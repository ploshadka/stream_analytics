from dataclasses import dataclass

from consumer.app.best_prices import BestPrices, BestPriceTracker
from consumer.app.midprice import MidPriceWindow
from consumer.app.orderbook import OrderBook
from shared.logging import get_logger
from shared.schema import OrderLogEvent

logger = get_logger("consumer.processor")


@dataclass
class Emit:
    best_bid: float | None
    best_ask: float | None
    mid_avg: float | None


class StreamProcessor:
    """
    Обрабатывает поток событий и поддерживает in-memory orderbook (книгу ордеров).

    Эмитит обновление только когда orderbook валиден и изменились best bid/ask
    (при этом обновляет среднее mid-price по окну 60).
    """

    def __init__(self) -> None:
        self.book = OrderBook()
        self.best = BestPriceTracker()
        self.mid = MidPriceWindow(maxlen=60)
        self._last_emitted: tuple[float | None, float | None] = (None, None)
        self._was_invalid: bool = False
        self._last_pos: int = -1

    def on_event(self, ev: OrderLogEvent) -> Emit | None:
        """Обрабатывает одно событие ордерлога и обновляет состояние."""

        # Применяем событие к orderbook (Action: 1/0/2)
        self._last_pos = ev.pos
        self._apply_action(ev)

        # Берём текущие лучшие цены
        bp = self.best.best()
        if not self._should_emit(bp):
            return None

        # Обновляет mid-window (self.mid)
        mid = self._update_mid(bp)
        cur = (bp.best_bid, bp.best_ask)
        self._last_emitted = cur
        self._was_invalid = False

        return Emit(best_bid=bp.best_bid, best_ask=bp.best_ask, mid_avg=mid)

    def _apply_action(self, ev: OrderLogEvent) -> None:
        action = ev.Action
        # Добавляем новый ордер в orderbook
        if action == 1:
            self._on_add(ev)
        # Убираем
        elif action == 0:
            self._on_cancel(ev)
        # Сводим со встречным
        elif action == 2:
            self._on_trade(ev)
        else:
            logger.error("unknown_action", extra={"action": action, "pos": ev.pos})

    def _should_emit(self, bp: BestPrices) -> bool:
        if not _is_valid_prices(bp):
            self._was_invalid = True
            return False

        cur = (bp.best_bid, bp.best_ask)
        # Если во время "пачки сделок" orderbook был невалиден, то эмитим один раз, когда
        # он снова станет валидным, даже если лучшие цены вернулись к прошлым значениям.
        if cur == self._last_emitted and not self._was_invalid:
            return False
        return True

    def _update_mid(self, bp: BestPrices) -> float | None:
        if bp.best_bid is None or bp.best_ask is None:
            return self.mid.avg()
        mid = (bp.best_bid + bp.best_ask) / 2.0
        self.mid.push(mid)
        return self.mid.avg()

    def _on_add(self, ev: OrderLogEvent) -> None:
        prev = self.book.upsert(ev.OrderID, side=ev.Side, price=ev.Price, size=ev.Size)
        if prev is not None:
            # Перезаписали существующий ордер: убираем старую цену из трекера лучших цен.
            self.best.remove(prev.side, prev.price)
        self.best.add(ev.Side, ev.Price)

    def _on_cancel(self, ev: OrderLogEvent) -> None:
        prev = self.book.remove(ev.OrderID)
        if prev is None:
            logger.error("cancel_unknown_order", extra={"order_id": ev.OrderID, "pos": ev.pos})
            return
        self.best.remove(prev.side, prev.price)

    def _on_trade(self, ev: OrderLogEvent) -> None:
        """Применяет сделку к ордеру в книге ордеров (orderbook)."""
        o = self.book.get(ev.OrderID)
        if o is None:
            logger.error("trade_unknown_order", extra={"order_id": ev.OrderID, "pos": ev.pos})
            return

        # Уменьшаем размер ордера на объём сделки
        new_size = o.size - int(ev.Size)

        # Частичное исполнение: ордер остаётся активным с уменьшенным объёмом.
        if new_size > 0:
            self.book.upsert(ev.OrderID, side=o.side, price=o.price, size=new_size)
            return

        # Исполнен полностью.
        # Размер стал <= 0 — удаляет ордер и убирает его цену из трекера best bid/ask
        self.book.remove(ev.OrderID)
        self.best.remove(o.side, o.price)

    def snapshot(self) -> dict:
        orders = self.book.to_snapshot()
        return {
            "last_pos": self._last_pos,
            "orders": orders,
            "mid_values": self.mid.to_snapshot(),
            "last_emitted": [self._last_emitted[0], self._last_emitted[1]],
            "was_invalid": self._was_invalid,
        }

    def load_snapshot(self, snap: dict) -> int:
        last_pos = int(snap.get("last_pos", -1))

        orders = _parse_snapshot_orders(snap)
        self.book.load_snapshot(orders)
        self.best.rebuild_from_orders(orders)

        mid_values = _parse_snapshot_mid_values(snap)
        self.mid.load_snapshot(mid_values)

        self._last_emitted = _parse_snapshot_last_emitted(snap)
        self._was_invalid = bool(snap.get("was_invalid", False))
        self._last_pos = last_pos
        return last_pos


def _is_valid_prices(bp: BestPrices) -> bool:
    if bp.best_bid is None or bp.best_ask is None:
        return True
    return bp.best_bid <= bp.best_ask


def _parse_snapshot_orders(snap: dict) -> list[tuple[int, str, float, int]]:
    raw_orders = snap.get("orders", [])
    orders: list[tuple[int, str, float, int]] = []
    if not isinstance(raw_orders, list):
        return orders
    for it in raw_orders:
        if not isinstance(it, (list, tuple)) or len(it) != 4:
            continue
        orders.append((int(it[0]), str(it[1]), float(it[2]), int(it[3])))
    return orders


def _parse_snapshot_mid_values(snap: dict) -> list[float]:
    raw_mid = snap.get("mid_values", [])
    if not isinstance(raw_mid, list):
        return []
    out: list[float] = []
    for x in raw_mid:
        try:
            out.append(float(x))
        except Exception:
            continue
    return out


def _parse_snapshot_last_emitted(snap: dict) -> tuple[float | None, float | None]:
    raw_last = snap.get("last_emitted")
    if not isinstance(raw_last, list) or len(raw_last) != 2:
        return None, None

    best_bid_raw = raw_last[0]
    best_ask_raw = raw_last[1]
    best_bid = float(best_bid_raw) if isinstance(best_bid_raw, (int, float, str)) else None
    best_ask = float(best_ask_raw) if isinstance(best_ask_raw, (int, float, str)) else None
    return best_bid, best_ask
