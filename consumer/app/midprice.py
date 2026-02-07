from collections import deque


class MidPriceWindow:
    def __init__(self, *, maxlen: int = 60) -> None:
        self._maxlen = maxlen
        self._values: deque[float] = deque(maxlen=maxlen)
        self._sum: float = 0.0

    def push(self, v: float) -> None:
        if len(self._values) == self._maxlen:
            self._sum -= self._values[0]
        self._values.append(v)
        self._sum += v

    def avg(self) -> float | None:
        if not self._values:
            return None
        return self._sum / float(len(self._values))

    def to_snapshot(self) -> list[float]:
        return list(self._values)

    def load_snapshot(self, values: list[float]) -> None:
        self._values = deque(values, maxlen=self._maxlen)
        self._sum = float(sum(values))
