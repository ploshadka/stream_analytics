FROM python:3.11-slim

WORKDIR /app/consumer

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app:/app/consumer

COPY consumer/requirements.txt /app/consumer/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /app/consumer/requirements.txt

COPY consumer/ /app/consumer/
COPY shared/ /app/shared/

CMD ["python", "-m", "consumer_app"]
