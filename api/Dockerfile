FROM python:3.11-slim

WORKDIR /app/api

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app:/app/api

COPY api/requirements.txt /app/api/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /app/api/requirements.txt

COPY api/ /app/api/
COPY shared/ /app/shared/

CMD ["uvicorn", "main:app", "--host", "0.0.0.0", "--port", "8000"]
