FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app

WORKDIR /app

RUN useradd --create-home --uid 10001 appuser

COPY streaming/requirements.txt /app/streaming/requirements.txt
RUN pip install --no-cache-dir -r /app/streaming/requirements.txt

COPY streaming/ /app/streaming/
COPY src/ /app/src/
COPY sql/ /app/sql/
COPY data/samples/ /app/data/samples/

USER appuser

CMD ["python", "-m", "streaming.consumer"]
