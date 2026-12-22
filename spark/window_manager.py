import json
import sqlite3
from pathlib import Path
from traffic_validator import TrafficValidator
from datetime import datetime, timezone


class WindowManager:

    def __init__(self, db_path):
        self.db_path = Path(db_path)

        # veritabanı dizini yoksa oluştur
        self.db_path.parent.mkdir(parents=True, exist_ok=True)

        self.connection = sqlite3.connect(self.db_path)
        self.connection.row_factory = sqlite3.Row
        self.validator = TrafficValidator()

        self.initialize_database()

    def initialize_database(self):

        # kafka'ya gönderilecek metrikleri kalici olarak sakla
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS metrics_outbox (
                message_id TEXT PRIMARY KEY,
                junction_id TEXT NOT NULL,
                payload TEXT NOT NULL,
                status TEXT NOT NULL DEFAULT 'PENDING'
                    CHECK (status IN ('PENDING', 'SENT')),
                created_at_utc TEXT NOT NULL,
                sent_at_utc TEXT
            )
        """)

        # pencere durumları ve bitiş mesajları
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS windows (
                run_id TEXT NOT NULL,
                junction_id TEXT NOT NULL,
                window_id INTEGER NOT NULL,
                status TEXT NOT NULL DEFAULT 'OPEN',
                expected_records INTEGER,
                window_end_payload TEXT,
                PRIMARY KEY (run_id, junction_id, window_id),
                CHECK (status IN ('OPEN', 'COMPLETE', 'INCOMPLETE'))
            )
        """)

        # her şeritten her simülasyon saniyesinde tek ölçüm
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS measurements (
                message_id TEXT PRIMARY KEY NOT NULL,
                run_id TEXT NOT NULL,
                junction_id TEXT NOT NULL,
                window_id INTEGER NOT NULL,
                lane_id TEXT NOT NULL,
                sim_time_s INTEGER NOT NULL,
                payload TEXT NOT NULL,
                UNIQUE (
                    run_id,
                    junction_id,
                    window_id,
                    lane_id,
                    sim_time_s
                )
            )
        """)

        # tekrar islenen micro-batch'leri takip etmek icin
        self.connection.execute("""
            CREATE TABLE IF NOT EXISTS processed_batches (
                stream_id TEXT NOT NULL,
                batch_id INTEGER NOT NULL,
                PRIMARY KEY (stream_id, batch_id)
            )
        """)

        self.connection.commit()

    def ensure_window(self, message):
        # pencere daha önce oluşturulmadıysa aç
        self.connection.execute("""
            INSERT INTO windows (run_id, junction_id, window_id)
            VALUES (?, ?, ?)
            ON CONFLICT (run_id, junction_id, window_id) DO NOTHING
        """, (
            message["run_id"],
            message["junction_id"],
            message["window_id"]
        ))

    def get_window(self, run_id, junction_id, window_id):
        return self.connection.execute("""
            SELECT * FROM windows
            WHERE run_id = ?
                AND junction_id = ?
                AND window_id = ?
        """, (
            run_id,
            junction_id,
            window_id
        )).fetchone()

    def invalidate_window(self, message):
        # çelişkili veri bulunan pencereyi geçersiz say
        self.connection.execute("""
            UPDATE windows
            SET status = 'INCOMPLETE'
            WHERE run_id = ?
                AND junction_id = ?
                AND window_id = ?
                AND status = 'OPEN'
        """, (
            message["run_id"],
            message["junction_id"],
            message["window_id"]
        ))


    def add_measurement(self, message):
        self.ensure_window(message)

        window = self.get_window(
            message["run_id"],
            message["junction_id"],
            message["window_id"]
        )

        # kapanmış pencerelere yeni ölçüm ekleme
        if window["status"] != "OPEN":
            return "WINDOW_CLOSED"

        try:
            self.connection.execute("""
                INSERT INTO measurements (
                    message_id,
                    run_id,
                    junction_id,
                    window_id,
                    lane_id,
                    sim_time_s,
                    payload
                )
                VALUES (?, ?, ?, ?, ?, ?, ?)
            """, (
                message["message_id"],
                message["run_id"],
                message["junction_id"],
                message["window_id"],
                message["lane_id"],
                message["sim_time_s"],
                json.dumps(message, ensure_ascii=False)
            ))

        except sqlite3.IntegrityError:
            # tekrar gelen ölçümün önceki içeriğini kontrol et
            existing = self.connection.execute("""
                SELECT payload
                FROM measurements
                WHERE message_id = ?
                    OR (
                        run_id = ?
                        AND junction_id = ?
                        AND window_id = ?
                        AND lane_id = ?
                        AND sim_time_s = ?
                    )
            """, (
                message["message_id"],
                message["run_id"],
                message["junction_id"],
                message["window_id"],
                message["lane_id"],
                message["sim_time_s"]
            )).fetchall()

            if len(existing) == 1:
                if json.loads(existing[0]["payload"]) == message:
                    return "DUPLICATE"

            # çelişkili ölçüm bulunan açık pencereleri kapat
            if existing:
                self.invalidate_window(message)

                for row in existing:
                    self.invalidate_window(json.loads(row["payload"]))

                return "CONFLICT"
            raise
        return "ADDED"

    def count_measurements(self, run_id, junction_id, window_id):
        result = self.connection.execute("""
            SELECT COUNT(*) AS received_records
            FROM measurements
            WHERE run_id = ?
                AND junction_id = ?
                AND window_id = ?
        """, (
            run_id,
            junction_id,
            window_id
        )).fetchone()

        return result["received_records"]

    

    def get_measurements(self, run_id, junction_id, window_id):
        rows = self.connection.execute("""
            SELECT payload
            FROM measurements
            WHERE run_id = ?
                AND junction_id = ?
                AND window_id = ?
            ORDER BY sim_time_s, lane_id
        """, (
            run_id,
            junction_id,
            window_id
        )).fetchall()

        # saklanan json metinlerini dictionary yapısına geri dönüştür
        return [json.loads(row["payload"]) for row in rows]

    def register_window_end(self, message):
        self.ensure_window(message)

        window = self.get_window(
            message["run_id"],
            message["junction_id"],
            message["window_id"]
        )

        if window["status"] != "OPEN":
            return "WINDOW_CLOSED"

        # aynı pencere için ikinci bitiş mesajını kaydetme
        if window["window_end_payload"] is not None:
            return "WINDOW_END_EXISTS"

        self.connection.execute("""
            UPDATE windows
            SET expected_records = ?,
                window_end_payload = ?
            WHERE run_id = ?
                AND junction_id = ?
                AND window_id = ?
        """, (
            message["expected_records"],
            json.dumps(message, ensure_ascii=False),
            message["run_id"],
            message["junction_id"],
            message["window_id"]
        ))

        return "REGISTERED"
    
    def check_window_consistency(self, measurements, window_end):
        # pencere boyunca değişmemesi gereken alanlar
        fields = (
            "run_id",
            "junction_id",
            "window_id",
            "scenario_id",
            "control_mode",
            "seed",
            "tls_id",
            "schema_version"
        )

        for measurement in measurements:
            for field in fields:
                if measurement[field] != window_end[field]:
                    return False

        return True

    def check_window_coverage(self, measurements, window_end):
        junction_id = window_end["junction_id"]
        window_id = window_end["window_id"]

        window_size = self.validator.window_size
        interval = self.validator.measurement_interval

        window_start = window_id * window_size
        window_end_time = window_start + window_size

        lane_ids = self.validator.lane_approaches[junction_id]

        # pencerede bulunması gereken tüm şerit ve zaman çiftleri
        expected_pairs = {
            (lane_id, sim_time)
            for lane_id in lane_ids
            for sim_time in range(
                window_start + interval,
                window_end_time + 1,
                interval
            )
        }

        # gerçekten alınan şerit ve zaman çiftleri
        received_pairs = {
            (measurement["lane_id"], measurement["sim_time_s"])
            for measurement in measurements
        }

        return expected_pairs == received_pairs

    def finalize_window(self, run_id, junction_id, window_id):
        window = self.get_window(run_id, junction_id, window_id)

        if window is None:
            return "WINDOW_NOT_FOUND"

        if window["status"] != "OPEN":
            return "WINDOW_CLOSED"

        if window["window_end_payload"] is None:
            return "WINDOW_END_MISSING"

        received_records = self.count_measurements(
            run_id,
            junction_id,
            window_id
        )

        expected_records = window["expected_records"]

        measurements = self.get_measurements(
            run_id,
            junction_id,
            window_id
        )

        window_end = json.loads(window["window_end_payload"])

        # pencerenin kayıt sayısını ve veri tutarlılığını kontrol et
        if (
            received_records == expected_records
            and expected_records > 0
            and self.check_window_consistency(measurements, window_end)
            and self.check_window_coverage(measurements, window_end)
        ):
            status = "COMPLETE"
        else:
            status = "INCOMPLETE"

        self.connection.execute("""
            UPDATE windows
            SET status = ?
            WHERE run_id = ?
                AND junction_id = ?
                AND window_id = ?
        """, (
            status,
            run_id,
            junction_id,
            window_id
        ))

        return status
    
    def is_batch_processed(self, stream_id, batch_id):
        result = self.connection.execute("""
            SELECT 1
            FROM processed_batches
            WHERE stream_id = ?
                AND batch_id = ?
        """, (
            stream_id,
            batch_id
        )).fetchone()

        return result is not None

    def mark_batch_processed(self, stream_id, batch_id):
        self.connection.execute("""
            INSERT INTO processed_batches (
                stream_id,
                batch_id
            )
            VALUES (?, ?)
            ON CONFLICT (stream_id, batch_id) DO NOTHING
        """, (
            stream_id,
            batch_id
        ))

    def add_outbox_message(self, message):
        if message["message_type"] == "performance":
            kafka_key = message["stream_id"]
        else:
            kafka_key = message["junction_id"]

        # metrik mesajını gönderimden once kaydet
        self.connection.execute("""
            INSERT INTO metrics_outbox (
                message_id,
                junction_id,
                payload,
                created_at_utc
            )
            VALUES (?, ?, ?, ?)
        """, (
            message["message_id"],
            kafka_key,
            json.dumps(message, ensure_ascii=False, allow_nan=False),
            message["processed_at_utc"]
        ))

    def get_pending_messages(self):
        # gönderim onayı alınmamış mesajları sırayla al
        return self.connection.execute("""
            SELECT message_id, junction_id, payload
            FROM metrics_outbox
            WHERE status = 'PENDING'
            ORDER BY rowid
        """).fetchall()

    def mark_message_sent(self, message_id):
        # kafka onayından sonra gönderim durumunu güncelle
        sent_at = datetime.now(timezone.utc).isoformat(
            timespec="milliseconds"
        ).replace("+00:00", "Z")

        self.connection.execute("""
            UPDATE metrics_outbox
            SET status = 'SENT',
                sent_at_utc = ?
            WHERE message_id = ?
                AND status = 'PENDING'
        """, (
            sent_at,
            message_id
        ))

    def close(self):
        self.connection.close()
