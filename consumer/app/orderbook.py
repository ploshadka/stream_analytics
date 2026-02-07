from dataclasses import dataclass


@dataclass
class Order:
    side: str  # 'B' (покупка) или 'S' (продажа)
    price: float
    size: int


class OrderBook:
    """L3 orderbook: хранит активные ордера по OrderID."""

    def __init__(self) -> None:
        self.orders: dict[int, Order] = {}

    def get(self, order_id: int) -> Order | None:
        return self.orders.get(order_id)

    def upsert(self, order_id: int, *, side: str, price: float, size: int) -> Order | None:
        """Создаёт ордер, если его не было, или обновляет, если он уже был."""
        prev = self.orders.get(order_id)
        self.orders[order_id] = Order(side=side, price=price, size=size)
        return prev

    def remove(self, order_id: int) -> Order | None:
        return self.orders.pop(order_id, None)

    def to_snapshot(self) -> list[tuple[int, str, float, int]]:
        # (id ордера, сторона, цена, объём)
        return [(oid, o.side, o.price, o.size) for oid, o in self.orders.items()]

    def load_snapshot(self, items: list[tuple[int, str, float, int]]) -> None:
        self.orders = {
            oid: Order(side=side, price=price, size=size) for oid, side, price, size in items
        }
