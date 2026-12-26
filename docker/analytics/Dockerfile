FROM python:3.12-slim

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    DUCKDB_PATH=/app/data/fintech_gold.duckdb

COPY docker/analytics/requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir -r /tmp/requirements.txt && \
    python3 -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL httpfs; INSTALL avro; INSTALL iceberg;'); con.close()" && \
    mkdir -p /app/data

CMD ["sleep", "infinity"]
