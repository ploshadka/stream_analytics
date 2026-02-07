import os


def get_env(name: str, default: str | None = None) -> str:
    """Читает обязательную переменную окружения (или возвращает значение по умолчанию)."""
    v = os.getenv(name, default)
    if v is None or v == "":
        raise RuntimeError(f"Missing env {name}")
    return v
