FROM python:3.11-slim

WORKDIR /app/kafka_transport

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app:/app/kafka_transport

COPY kafka_transport/requirements.txt /app/kafka_transport/requirements.txt
RUN pip install --no-cache-dir --upgrade pip \
    && pip install --no-cache-dir -r /app/kafka_transport/requirements.txt

COPY kafka_transport/ /app/kafka_transport/
COPY shared/ /app/shared/

CMD ["python", "-m", "transport_app"]
