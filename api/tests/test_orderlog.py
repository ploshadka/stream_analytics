import itertools
from pathlib import Path

import numpy as np
from fastapi.testclient import TestClient

from api.main import app


def _make_npz(tmp_path: Path) -> Path:
    dtype = [
        ("DateTime", "<i8"),
        ("OrderID", "<i8"),
        ("Price", "<f8"),
        ("Size", "<u4"),
        ("Action", "i1"),
        ("Side", "S1"),
        ("DealID", "<i8"),
        ("DealPrice", "<f8"),
    ]
    arr = np.zeros(3, dtype=dtype)
    arr[0] = (1, 10, 100.0, 5, 1, b"B", 0, 0.0)
    arr[1] = (2, 11, 101.0, 5, 1, b"S", 0, 0.0)
    arr[2] = (3, 10, 100.0, 2, 2, b"B", 99, 100.0)
    p = tmp_path / "GAZP.npz"
    np.savez(p, arr_0=arr)
    return p


def test_orderlog_requires_symbol() -> None:
    c = TestClient(app)
    r = c.get("/orderlog")
    assert r.status_code == 400


def test_orderlog_unknown_symbol_is_404(tmp_path: Path, monkeypatch) -> None:
    npz = _make_npz(tmp_path)
    monkeypatch.setenv("ORDERLOG_DIR", str(npz.parent))
    c = TestClient(app)
    r = c.get("/orderlog", params={"symbol": "GADDZP", "from": 0, "to": 1})
    assert r.status_code == 404


def test_orderlog_returns_range(tmp_path: Path, monkeypatch) -> None:
    npz = _make_npz(tmp_path)
    monkeypatch.setenv("ORDERLOG_DIR", str(npz.parent))
    c = TestClient(app)
    r = c.get("/orderlog", params={"symbol": "GAZP", "from": 1, "to": 3, "format": "json"})
    assert r.status_code == 200
    data = r.json()
    assert len(data) == 2
    assert data[0]["pos"] == 1
    assert data[0]["stream"] == "GAZP"
    assert data[0]["schema"] == "orderlog.v1"
    assert data[1]["pos"] == 2


def test_orderlog_ndjson_stream(tmp_path: Path, monkeypatch) -> None:
    npz = _make_npz(tmp_path)
    monkeypatch.setenv("ORDERLOG_DIR", str(npz.parent))
    c = TestClient(app)
    with c.stream(
        "GET", "/orderlog", params={"symbol": "GAZP", "from": 0, "to": 2, "format": "ndjson"}
    ) as r:
        assert r.status_code == 200
        lines = [ln for ln in itertools.islice((x for x in r.iter_lines() if x), 2)]
    assert len(lines) == 2
    assert '"pos": 0' in lines[0]


def test_online_streams_ndjson(tmp_path: Path, monkeypatch) -> None:
    npz = _make_npz(tmp_path)
    monkeypatch.setenv("ORDERLOG_DIR", str(npz.parent))
    c = TestClient(app)
    with c.stream("GET", "/online", params={"symbol": "GAZP", "from": 1, "keepalive": 0}) as r:
        assert r.status_code == 200
        lines = [ln for ln in itertools.islice((x for x in r.iter_lines() if x), 2)]
    assert len(lines) == 2
    assert '"pos": 1' in lines[0]
