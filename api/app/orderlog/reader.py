import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np


@dataclass(frozen=True)
class OrderLogData:
    symbol: str
    records: Any  # структурированный массив NumPy

    @property
    def size(self) -> int:
        return int(self.records.shape[0])


# Кэшируем загруженный ордерлог, чтобы не читать один и тот же файл с диска повторно.
_cache: dict[str, OrderLogData] = {}


def available_symbols() -> set[str]:
    """
    Сканируем директорию и берём все файлы *.npz.
    """
    directory = os.getenv("ORDERLOG_DIR")
    if not directory:
        return set()
    p = Path(directory)
    return {f.stem for f in p.glob("*.npz")}


def load_orderlog_from_env(symbol: str) -> OrderLogData:
    path = _path_for_symbol(symbol)
    return _load_orderlog(path, symbol)


def _path_for_symbol(symbol: str) -> str:
    directory = os.getenv("ORDERLOG_DIR")
    if directory:
        return str(Path(directory) / f"{symbol}.npz")
    raise RuntimeError("ORDERLOG_DIR env is not set")


def _load_orderlog(path: str, symbol: str) -> OrderLogData:
    cached = _cache.get(symbol)
    if cached is not None:
        return cached

    obj = np.load(path, allow_pickle=False)
    if not obj.files:
        raise RuntimeError("npz has no arrays")
    arr = obj[obj.files[0]]
    data = OrderLogData(symbol=symbol, records=arr)
    _cache[symbol] = data
    return data
