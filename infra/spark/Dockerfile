# spark, java ve python hazır gelen temel imaj
FROM spark:4.0.1-scala2.13-java17-python3-ubuntu

# spark uygulamasının calisma dizini
WORKDIR /app

# spark ile kafka arasındaki bağlantı paketi
ENV SPARK_KAFKA_PACKAGE=org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1

# python çıktılarının beklemeden loglara yazılması
ENV PYTHONUNBUFFERED=1 

# ivy paketlerinin indirileceği yazılabilir dizin
ENV SPARK_IVY_DIR=/tmp/.ivy2

# dizin izinlerini düzenlemek icin root kullanıcısına geç
USER root

# spark icin gerekli python kütüphaneleri
COPY infra/spark/requirements.txt /app/requirements.txt
RUN pip install --no-cache-dir -r /app/requirements.txt

# ivy ve state dizinlerinin yazma izinlerini ayarla
RUN mkdir -p /tmp/.ivy2 /app/state && \
    chown -R 185:185 /tmp/.ivy2 /app/state

# güvenlik icin tekrar spark kullanıcısına geç
USER 185:185