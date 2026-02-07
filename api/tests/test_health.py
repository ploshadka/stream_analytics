from fastapi.testclient import TestClient

from api.main import app


def test_health_ok() -> None:
    c = TestClient(app)
    r = c.get("/health")
    assert r.status_code == 200
    data = r.json()
    assert data["status"] == "ok"
    assert "active_streams" in data
