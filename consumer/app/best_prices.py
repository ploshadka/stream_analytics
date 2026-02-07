import heapq
from dataclasses import dataclass


@dataclass
class BestPrices:
    best_bid: float | None
    best_ask: float | None


class BestPriceTracker:
    """
    Поддерживает лучшие цены bid/ask.
    Реализация: ленивые кучи (heaps) + счётчики по каждой цене.
    """

    def __init__(self) -> None:
        """Инициализирует пустые структуры для bid/ask."""

        # max-куча: храним -price, чтобы heapq (min-heap) работал как max-heap
        self._bid_heap: list[float] = []
        self._ask_heap: list[float] = []  # min-куча: min элемент всегда сверху
        self._bid_counts: dict[float, int] = {}
        self._ask_counts: dict[float, int] = {}

    def add(self, side: str, price: float) -> None:
        """
        Добавляет цену в трекер: увеличивает счётчик и обновляет кучу,
        чтобы быстро находить лучшую bid/ask цену.
        """
        # Увеличиваем счётчик для bid
        if side == "B":
            self._bid_counts[price] = self._bid_counts.get(price, 0) + 1
            heapq.heappush(self._bid_heap, -price)
            return
        # Увеличиваем счетчик для ask
        self._ask_counts[price] = self._ask_counts.get(price, 0) + 1
        heapq.heappush(self._ask_heap, price)

    def remove(self, side: str, price: float) -> None:
        """Убирает цену из трекера (уменьшает счётчик; из кучи удаляем лениво)."""
        if side == "B":
            c = self._bid_counts.get(price, 0)
            if c <= 1:
                self._bid_counts.pop(price, None)
            else:
                self._bid_counts[price] = c - 1
            return

        c = self._ask_counts.get(price, 0)
        if c <= 1:
            self._ask_counts.pop(price, None)
        else:
            self._ask_counts[price] = c - 1

    def best(self) -> BestPrices:
        """Возвращает текущие лучшие цены (best_bid/best_ask)."""
        best_bid = self._peek_bid()
        best_ask = self._peek_ask()
        return BestPrices(best_bid=best_bid, best_ask=best_ask)

    def reset(self) -> None:
        """Очищает трекер (heap + счётчики)."""
        self._bid_heap = []
        self._ask_heap = []
        self._bid_counts = {}
        self._ask_counts = {}

    def rebuild_from_orders(self, items: list[tuple[int, str, float, int]]) -> None:
        """Пересобирает трекер из набора ордеров (например, из снапшота)."""
        self.reset()
        for _oid, side, price, _size in items:
            self.add(side, price)

    def _peek_bid(self) -> float | None:
        """Возвращает best_bid, удаляя из кучи неактуальные цены (ленивая очистка)."""
        while self._bid_heap:
            price = -self._bid_heap[0]
            if self._bid_counts.get(price, 0) > 0:
                return price
            heapq.heappop(self._bid_heap)
        return None

    def _peek_ask(self) -> float | None:
        """Возвращает best_ask, удаляя из кучи неактуальные цены (ленивая очистка)."""
        while self._ask_heap:
            price = self._ask_heap[0]
            if self._ask_counts.get(price, 0) > 0:
                return price
            heapq.heappop(self._ask_heap)
        return None
