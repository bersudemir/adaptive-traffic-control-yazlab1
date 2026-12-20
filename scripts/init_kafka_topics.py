import os
import json
from pathlib import Path

from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

# Proje ana dizini
PROJECT_ROOT = Path(__file__).resolve().parents[1]

# Ortak sistem ayarları dosyasının yolu
SETTINGS_PATH = PROJECT_ROOT / "shared" / "config" / "settings.json"

# Ortak sistem ayarlarını JSON'dan okur
with open(SETTINGS_PATH, encoding="utf-8") as file:
    settings = json.load(file)

# Kafka ayarlarını alır
kafka_settings = settings["kafka"]

topic_names = list(kafka_settings["topics"].values())
partitions = kafka_settings["partitions"]
replication_factor = kafka_settings["replication_factor"]

# Okunan ayarları kontrol eder
print("Topic isimleri:", topic_names)
print("Partition sayisi:", partitions)
print("Replication factor:", replication_factor)

# Çalışma ortamını belirle
runtime_environment = os.getenv("KAFKA_ENV", "windows")

# Çalışma ortamının geçerli olup olmadığına bak
if runtime_environment not in kafka_settings["bootstrap_servers"]:
    raise ValueError(
        f"Gecersiz Kafka ortami: {runtime_environment}"
    )

# Çalışma ortamına uygun Kafka bağlantı adresini alır
bootstrap_servers = kafka_settings["bootstrap_servers"][runtime_environment]

print("Calisma ortami:", runtime_environment)

# Kafka yönetim istemcisi
admin_client = AdminClient({
    "bootstrap.servers": bootstrap_servers,
    "broker.address.family": "v4"
})

# Kafka üzerindeki mevcut topic bilgilerini listeler
metadata = admin_client.list_topics(timeout=10)
existing_topics = metadata.topics

print("Kafka baglanti adresi:", bootstrap_servers)
print("Mevcut topicler:", sorted(existing_topics.keys()))

# Henüz oluşturulmamış topicleri belirle
topics_to_create = []

for topic_name in topic_names:
    if topic_name not in existing_topics:
        new_topic = NewTopic(
            topic_name,
            num_partitions=partitions,
            replication_factor=replication_factor
        )

        topics_to_create.append(new_topic)

    else:
        topic_metadata = existing_topics[topic_name]

        actual_partitions = len(topic_metadata.partitions)

        actual_replication_factors = {
            len(partition.replicas)
            for partition in topic_metadata.partitions.values()
        }

        # Mevcut topic ayarlarını ortak yapılandırmayla karşılaştır
        if (
            actual_partitions != partitions
            or actual_replication_factors != {replication_factor}
        ):
            raise RuntimeError(
                f"{topic_name}: Topic ayarlari uyusmuyor!"
            )

        print(f"[DOGRULANDI] {topic_name}")

# Eksik topicleri oluşturur
if topics_to_create:
    results = admin_client.create_topics(
        topics_to_create,
        request_timeout=30
    )

    for topic_name, future in results.items():
        try:
            future.result()
            print(f"[OLUSTURULDU] {topic_name}")

        except KafkaException as error:
            print(f"[HATA] {topic_name}: {error}")
            raise

else:
    print("Tum topicler zaten mevcut.")

print("Kafka topic hazirligi tamamlandi.")