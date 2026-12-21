FROM python:3.12.10-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1

COPY infra/clickhouse-writer/requirements.txt requirements.txt
RUN pip install --no-cache-dir -r requirements.txt

COPY clickhouse_writer/ /app/clickhouse_writer/
COPY shared/ /app/shared/

CMD ["python", "/app/clickhouse_writer/consumer.py"]