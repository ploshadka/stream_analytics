import json
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Any

import httpx


@dataclass(frozen=True)
class ApiConfig:
    base_url: str


def fetch_symbols(client: httpx.Client, cfg: ApiConfig) -> list[str]:
    r = client.get(f"{cfg.base_url}/symbols", timeout=5.0)
    r.raise_for_status()
    payload = r.json()
    if not isinstance(payload, dict):
        raise RuntimeError("Unexpected /symbols payload")

    raw = payload.get("symbols", [])
    if not isinstance(raw, list):
        raise RuntimeError("Unexpected /symbols payload")

    out: list[str] = []
    for x in raw:
        if isinstance(x, str) and x:
            out.append(x)

    return out


def iter_orderlog_batch(
    client: httpx.Client, cfg: ApiConfig, *, symbol: str, from_pos: int, to_pos: int
) -> Iterator[dict[str, Any]]:
    """Делает потоковое чтение батча из REST и отдаёт события по одному, не держа весь ответ в памяти."""
    with client.stream(
        "GET",
        f"{cfg.base_url}/orderlog",
        params={"symbol": symbol, "from": from_pos, "to": to_pos, "format": "ndjson"},
        timeout=30.0,
    ) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if not line:
                continue
            yield json.loads(line)


def iter_online_events(
    client: httpx.Client, cfg: ApiConfig, *, symbol: str, from_pos: int
) -> Iterator[dict]:
    with client.stream(
        "GET",
        f"{cfg.base_url}/online",
        params={"symbol": symbol, "from": from_pos},
        timeout=None,
    ) as r:
        r.raise_for_status()
        for line in r.iter_lines():
            if not line:
                # Keepalive от API (пустая строка). Используем как таймерный сигнал для transport.
                yield {"_heartbeat": True}
                continue
            yield json.loads(line)
