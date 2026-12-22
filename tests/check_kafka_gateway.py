
import argparse
import json
import time
from collections import Counter
from uuid import uuid4

from confluent_kafka import Consumer, TopicPartition
from jsonschema import Draft202012Validator, FormatChecker


# JSON dosyalarini okumak icin yardimci fonksiyon.
def load_json(path):
    with open(path, encoding="utf-8") as file:
        return json.load(file)


# Ortak sistem ayarlari ve mesaj sozlesmesi okunur.
settings = load_json("shared/config/settings.json")
junctions = load_json("shared/config/junctions.json")
schema = load_json("shared/contracts/traffic_raw.schema.json")


# Test parametreleri terminalden alinir.
parser = argparse.ArgumentParser()

parser.add_argument(
    "--run-id",
    required=True,
    help="Test edilecek simulasyonun kimligi"
)

parser.add_argument(
    "--duration",
    type=int,
    default=30,
    help="Test edilen simulasyonun suresi"
)

parser.add_argument(
    "--kafka-environment",
    choices=list(settings["kafka"]["bootstrap_servers"]),
    default="windows"
)

args = parser.parse_args()

target_run_id = args.run_id
duration = args.duration

window_size = settings["simulation"]["window_size_s"]
measurement_interval = settings["simulation"]["measurement_interval_s"]

topic = settings["kafka"]["topics"]["raw"]


# Test edilen simulasyonun tam pencerelerden olusmasi gerekir.
if duration <= 0 or duration % window_size != 0:
    raise ValueError(
        "Simulasyon suresi pencere suresinin kati olmalidir."
    )


# Mevcut Gateway saniyelik olcum yapmaktadir.
if measurement_interval != 1:
    raise ValueError(
        "Test su anda 1 saniyelik olcumleri destekler."
    )

window_count = duration // window_size


# Kavsak ve serit sayilari ortak konfigurasyondan hesaplanir.
junction_count = len(junctions["junctions"])

lane_count = sum(
    len(approach["lane_ids"])
    for junction in junctions["junctions"]
    for approach in junction["approaches"]
)


# Beklenen mesaj sayilari simulasyon suresine gore hesaplanir.
expected_measurements = (
    lane_count * (duration // measurement_interval)
)

expected_window_ends = junction_count * window_count

expected_total = (
    expected_measurements + expected_window_ends
)


# Kafka'dan okunan mesajlarin JSON semasina uygunlugu kontrol edilir.
validator = Draft202012Validator(
    schema,
    format_checker=FormatChecker()
)


# Test amacli Kafka Consumer olusturulur.
# Benzersiz grup kimligi diger Consumer'lardan bagimsizlik saglar.
# Otomatik offset kaydetme kapatilir.
consumer = Consumer({
    "bootstrap.servers": settings["kafka"]["bootstrap_servers"][
        args.kafka_environment
    ],
    "broker.address.family": "v4",
    "group.id": f"gateway-test-{uuid4()}",
    "enable.auto.commit": False,
    "auto.offset.reset": "earliest"
})

messages = []

print("B5 - KAFKA GATEWAY TESTI")
print("=" * 60)
print(f"Run ID: {target_run_id}")
print(f"Simulasyon suresi: {duration}")
print(f"Beklenen toplam mesaj: {expected_total}")

try:

    # Ortak mimaride traffic.raw tek partition kullanir.
    partition = TopicPartition(topic, 0)

    # Low ilk erisilebilir offset, high sonraki yazilacak offset'tir.
    low, high = consumer.get_watermark_offsets(
        partition,
        timeout=10
    )

    if low == high:
        raise RuntimeError("Kafka topic'inde okunacak mesaj yok.")

    # Okuma ilk erisilebilir mesajdan baslatilir.
    consumer.assign([
        TopicPartition(topic, 0, low)
    ])

    # Testin sonsuza kadar beklemesini engelleyen sure siniri.
    deadline = time.monotonic() + 30

    next_offset = low

    while time.monotonic() < deadline:

        # Baslangicta belirlenen offset sinirina ulasilinca durulur.
        if next_offset >= high:
            break

        record = consumer.poll(1.0)

        if record is None:
            continue

        # Kafka kaynakli okuma hatalari kontrol edilir.
        if record.error():
            raise RuntimeError(str(record.error()))

        next_offset = record.offset() + 1

        # Test basladiktan sonra eklenen mesajlar dahil edilmez.
        if record.offset() >= high:
            break

        # Kafka mesaji byte biciminden Python sozlugune donusturulur.
        try:
            message = json.loads(record.value().decode("utf-8"))
        except (json.JSONDecodeError, UnicodeDecodeError):
            print(f"[WARNING] Invalid JSON at offset={record.offset()}")
            continue

        # Yalnizca secilen simulasyona ait mesajlar incelenir.
        if message["run_id"] != target_run_id:
            continue

        # Mesaj sozlesmesi dogrulanir.
        validator.validate(message)

        # Kafka mesaj anahtari ile kavsak kimligi karsilastirilir.
        key = record.key().decode("utf-8")

        assert key == message["junction_id"]

        messages.append(message)

    # Belirlenen offset sinirina kadar okuma tamamlanmalidir.
    assert next_offset >= high, (
        "Kafka okuma islemi tamamlanamadi."
    )

finally:

    # Test tamamlandiginda veya hata olustugunda baglanti kapatilir.
    consumer.close()


# MESAJ SAYISI VE KIMLIK KONTROLLERI

counts = Counter(
    message["message_type"]
    for message in messages
)

assert len(messages) == expected_total

assert counts["measurement"] == expected_measurements

assert counts["window_end"] == expected_window_ends


# Mesaj kimliklerinin benzersiz olmasi kontrol edilir.
assert len({
    message["message_id"]
    for message in messages
}) == expected_total


# PENCERE BUTUNLUGU KONTROLLERI

for window_id in range(window_count):

    print(f"\nPencere: {window_id}")

    for junction in junctions["junctions"]:

        junction_id = junction["junction_id"]

        # Kavsaga ait tum giris seritleri belirlenir.
        lanes = {
            lane_id
            for approach in junction["approaches"]
            for lane_id in approach["lane_ids"]
        }

        # Ilgili kavsak ve pencereye ait mesajlar secilir.
        group = [
            message for message in messages
            if message["junction_id"] == junction_id
            and message["window_id"] == window_id
        ]

        # Olcum ve pencere sonu mesajlari ayrilir.
        measurements = [
            message for message in group
            if message["message_type"] == "measurement"
        ]

        endings = [
            message for message in group
            if message["message_type"] == "window_end"
        ]

        # Beklenen olcum sayisi ortak ayarlardan hesaplanir.
        expected = len(lanes) * (
            window_size // measurement_interval
        )

        assert len(measurements) == expected
        assert len(endings) == 1

        # Window_end icerigi ve mesaj siralamasi dogrulanir.
        assert endings[0]["expected_records"] == expected

        assert endings[0]["sim_time_s"] == (
            (window_id + 1) * window_size
        )

        assert group[-1]["message_type"] == "window_end"

        # Pencerenin baslangic ve bitis saniyeleri belirlenir.
        start = window_id * window_size + 1
        end = (window_id + 1) * window_size

        # Her saniye icin beklenen serit-zaman eslesmeleri.
        expected_pairs = {
            (second, lane_id)
            for second in range(start, end + 1)
            for lane_id in lanes
        }

        # Kafka'dan gercekte okunan serit-zaman eslesmeleri.
        actual_pairs = [
            (message["sim_time_s"], message["lane_id"])
            for message in measurements
        ]

        # Tekrarlanan veya eksik olcum olup olmadigi kontrol edilir.
        assert len(actual_pairs) == len(set(actual_pairs))
        assert set(actual_pairs) == expected_pairs

        print(
            f"[OK] {junction_id}: "
            f"{expected} olcum + 1 window_end"
        )


# TEST SONUCLARININ RAPORLANMASI

print("\n" + "=" * 60)
print("TEST SONUCLARI")
print("=" * 60)

print(f"Okunan toplam mesaj: {len(messages)}")
print(f"Olcum mesaji: {counts['measurement']}")
print(f"Pencere sonu mesaji: {counts['window_end']}")
print("JSON sozlesmesi: Gecerli")
print("Kafka mesaj anahtarlari: Dogru")
print("Mesaj kimlikleri: Benzersiz")
print("Pencere butunlugu: Dogru")

print("\n[OK] Kafka Gateway testi basarili.")
