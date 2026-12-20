FROM python:3.12.10-slim

# container içindeki calisma dizini
WORKDIR /app

# gerekli python kütüphaneleri
COPY infra/kafka-init/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# topic olusturma scripti ve ortak ayarlar
COPY scripts/init_kafka_topics.py scripts/init_kafka_topics.py
COPY shared/config/settings.json shared/config/settings.json

# docker icin kafka bağlantı adresinin seçilmesi
ENV KAFKA_ENV=docker

# container basladığında çalışacak script
CMD ["python", "scripts/init_kafka_topics.py"]