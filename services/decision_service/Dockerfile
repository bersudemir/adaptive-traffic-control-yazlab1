
FROM python:3.12.10-slim

WORKDIR /app

ENV PYTHONUNBUFFERED=1
ENV PYTHONDONTWRITEBYTECODE=1

# Python bagimliliklari
COPY services/decision_service/requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir -r /tmp/requirements.txt

# Karar algoritmasi ve ortak config dosyalari
COPY services/decision_service/ services/decision_service/
COPY shared/ shared/

ENTRYPOINT ["python", "-m", "services.decision_service.main"]

CMD ["--kafka-environment", "docker"]
