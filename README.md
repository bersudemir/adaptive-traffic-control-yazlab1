# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

**Kocaeli Üniversitesi | Teknoloji Fakültesi | Bilişim Sistemleri Mühendisliği**

**Yazılım Geliştirme – I, Proje II | Grup 59 | 2026–2027 Güz**

18 final deneyinin tamamı geçerli olarak tamamlandı. Bu çalışmada adaptif kontrol, sabit zamanlı kontrole göre trafik performansında iyileşme sağlamadı; veri akışı ve otomatik plan uygulaması ise doğrulandı.

[Kurulum](#8-kurulum-ve-çalıştırma) · [Testler](#testler-ve-doğrulama) · [Deneyler](#10-deney-çalıştırma-ve-çıktı-yönetimi) · [Sonuçlar](#11-final-deney-sonuçları) · [Rapor](docs/Grup59_Akademik_Rapor.docx)

## 1. Amaç ve kapsam

Projenin amacı, gerçek bir kentsel yol ağında trafik ölçümlerinden yararlanarak önceden tanımlanmış sinyal planlarını eşik tabanlı biçimde seçmek ve sabit zamanlı kontrol ile adaptif kontrolün performansını karşılaştırmaktır. Analiz, karar üretimi ve sinyal uygulama ayrı servis sorumluluklarıdır. Sistem bir simülasyon prototipidir; gerçek trafik ışıklarına bağlanmaz.

Denizli'de Ulus Caddesi üzerindeki OpenStreetMap kaynaklı üç bağlantılı kavşak kullanılır:

| Kavşak | Konum | Faz sayısı | İzlenen giriş şeridi |
|---|---|---:|---:|
| J1 | Ulus – Çamlık | 6 | 7 |
| J2 | Ulus – Doğan Demircioğlu | 4 | 6 |
| J3 | Ulus – Bursa | 4 | 6 |

Toplam 19 giriş şeridi izlenir. Ağ ve kavşak eşleştirmeleri `simulation/network/` ve `shared/config/junctions.json` içinde tutulur. Harita kaynağı: © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright).

## 2. Mimari ve görev paylaşımı

```mermaid
flowchart TB
    subgraph SIM["Simülasyon ve kontrol"]
        S[SUMO] <-->|TraCI| G[SUMO Gateway]
    end
    subgraph BUS["Apache Kafka — mesaj katmanı"]
        R[traffic.raw]
        M[traffic.metrics]
        C[traffic.commands]
        E[traffic.events]
        P[traffic.performance]
    end
    G --> R --> SP[Spark Structured Streaming]
    SP --> M --> D[Decision Service]
    D --> C --> G
    G --> E
    SP --> P
    M --> W[ClickHouse Writer]
    C --> W
    E --> W
    P --> W
    W --> DB[(ClickHouse)] --> F[Grafana]
    I[kafka-init] -.-> BUS
```

Sekiz Compose servisi içinde `kafka-init` topic oluşturur; diğer servisler ölçüm, analiz, karar, uygulama, saklama ve görselleştirme görevlerini yürütür. SUMO, Gateway konteynerinde çalışır.

- Bersu: SUMO ağı, trafik senaryoları, TraCI ölçümleri, Kafka üretici/tüketici, karar politikası, güvenli plan uygulama ve trafik deneyleri.
- Nesli: Kafka altyapısı, Spark pencere analizi, ClickHouse, Grafana, sistem performans ölçümü ve ortak Compose entegrasyonu.

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `traffic.raw` | Gateway | Spark | Şerit ölçümleri ve pencere sonu mesajları |
| `traffic.metrics` | Spark | Decision Service, veri kayıt katmanı | Kavşak/yaklaşım metrikleri |
| `traffic.commands` | Decision Service | Gateway, veri kayıt katmanı | KEEP / SWITCH kararları |
| `traffic.events` | Gateway | Veri kayıt katmanı | Kabul, uygulama, ret, timeout ve diğer kontrol olayları |
| `traffic.performance` | Spark | Veri kayıt katmanı | İşleme süresi, kayıt sayıları ve pencere bütünlüğü |

Her topic tek partition ve replication factor 1 ile çalışır. `traffic.metrics` kavşak ve yaklaşım tablolarına, diğer üç çıktı topic’i kendi komut, olay ve performans tablolarına yazılır. Ham ölçümler ClickHouse’a doğrudan yazılmaz.

Mesaj sözleşmeleri `shared/contracts/` dizinindedir. Mevcut şema sürümü 1.1'dir. Trafik kontrol mesajlarının anahtarı kavşak kimliğidir. Her koşunun benzersiz `run_id` değeri bulunur.

## 3. Ortam ve bağımlılıklar

Geliştirmede Python 3.12.10 ve SUMO 1.28.0 kullanılmıştır. Windows yerel çalıştırma için SUMO kurulumu ve `SUMO_HOME`; konteyner çalıştırma için Docker Desktop/Linux container motoru gerekir. Kafka 4.1.1, Spark 4.0.1, ClickHouse 25.8 ve Grafana 12.3.0 Compose ortamında kullanılır.

Proje kökünde PowerShell:

```powershell
# Yeni bir ortam kuruluyorsa Python 3.12 ile sanal ortam oluşturulur.
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r services/sumo_gateway/requirements.txt
python -m pip install -r services/decision_service/requirements.txt
```

Mevcut `.venv` varsa yeniden oluşturmak gerekmez. Windows'ta kurulu SUMO dizini kullanılmalıdır:

```powershell
$env:SUMO_HOME = "C:\SUMO_KURULUM_DIZINI"
Test-Path "$env:SUMO_HOME\bin\sumo.exe"
```

`SUMO_KURULUM_DIZINI` yerel kurulum yoluyla değiştirilmelidir. Doğrudan `.\.venv\Scripts\python.exe` kullanmak da mümkündür. Bağımlılık sürümleri requirements dosyalarında sabitlenmiştir. Docker Gateway imajında PROJ veri yolu `PROJ_DATA` ve `PROJ_LIB` ile tanımlanır.

## 4. Dizin yapısı ve yapılandırma

| Dizin / dosya | Görev |
|---|---|
| `simulation/network/` | OSM ve SUMO yol ağı |
| `simulation/routes/` | S1, S2, S3 rota ve talep tanımları |
| `simulation/scenarios/` | SUMO senaryo yapılandırmaları |
| `simulation/signals/` | P0, P1, P2 sinyal programları |
| `services/sumo_gateway/` | Ölçüm, Kafka aktarımı, lockstep, kontrol ve performans |
| `services/decision_service/` | Yoğunluk analizi ve karar üretimi |
| `shared/config/` | Ortak çalışma ve deney parametreleri |
| `shared/contracts/` | JSON Schema mesaj sözleşmeleri ve örnekler |
| `spark/` | Structured Streaming, pencere biriktirme ve metrik üretimi |
| `clickhouse_writer/` | Kafka mesajlarının ClickHouse tablolarına yazılması |
| `infra/` | Compose, Dockerfile, SQL ve Grafana provisioning |
| `scripts/` | Rota/plan üretimi, deney ve karşılaştırma araçları |
| `tests/` | Bağımsız ve hedefli entegrasyon testleri |
| `experiments/results/` | Yerel deney çıktıları (Git dışında) |

`settings.json`: örnekleme 1 s, pencere 10 s, Kafka adresleri/topic'leri, 30 s karar timeout, 2 ardışık HIGH pencere, P0 başlangıç planı, 90 s çevrim ve 15 s yeşil süre aktarımı. `experiment_settings.json`: 300 s warmup, 90 s minimum plan çalışma süresi. `decision_thresholds.json`: kavşak bazlı eşikler. `scenarios.json`: trafik talebi, şerit kapanması ve 1800 s koşu süresi.

![SUMO yol ağı — © OpenStreetMap contributors](docs/gorseller/042_sekil_1.png)

*SUMO yol ağı — © OpenStreetMap contributors*

- [Üç kavşağın yakın görünümü](docs/gorseller/044_sekil_2.png)

- [S1 simülasyon görünümü](docs/gorseller/046_sekil_3.png)

## 5. Trafik senaryoları

| Senaryo | Talep ve olay |
|---|---|
| S1 — Normal | Ana yol rotası başına 450 araç/saat, yan yol rotası başına 150 araç/saat |
| S2 — Talep artışı | 0–600 s ve 1200–1800 s normal; 600–1200 s ana yol rotası başına 900 araç/saat; yan yol 150 araç/saat |
| S3 — Şerit kapanması | S1 talebi; J2 batı girişindeki `1392830025#9_0` şeridi 600–1200 s aralığında Gateway/LaneClosure ile kapatılır |

Talep değerleri rota tanımlarıdır; gerçekleşen giriş ve varış sayıları simülasyon sonucunda değişebilir. Aynı senaryo ve seed için fixed/adaptive koşular aynı rota ve başlangıç koşullarını kullanır.

## 6. Sinyal planları ve karar politikası

Her kavşakta 90 saniyelik üç statik plan vardır. P0 dengeli başlangıç planı; P1 ana yol öncelikli; P2 yan yol önceliklidir. P1/P2 için ana ve temel yan yol yeşil fazları arasında 15 saniye aktarılır. Sinyal durumları ve diğer geçiş fazları korunur.

| Kavşak | P0 faz süreleri (s) | P1 | P2 |
|---|---|---|---|
| J1 | 33,6,33,6,6,6 | 48,6,18,6,6,6 | 18,6,48,6,6,6 |
| J2/J3 | 39,6,39,6 | 54,6,24,6 | 24,6,54,6 |

Eşikler, ilgili yol grubunun yaklaşım ortalama kuyruklarının toplamına uygulanır. LOW: değer low eşiğinin altında; MEDIUM: low dahil, high hariç; HIGH: high ve üzeri.

| Kavşak | Ana low / high | Yan low / high |
|---|---:|---:|
| J1 | 2 / 9 | 1 / 3 |
| J2 | 3 / 14 | 1 / 2,5 |
| J3 | 1 / 5 | 1 / 3 |

Eşikler pilot kalibrasyonla belirlenmiş olup global optimum oldukları iddia edilmez. Final deneylerinin tamamında aynı eşikler kullanıldı.

- Fixed mod her zaman P0 kullanır. Adaptive mod da ilk 300 s P0 kullanır; warmup pencereleri HIGH sayaçlarına katılmaz.
- Adaptive modda art arda iki HIGH pencere oluştuğunda ilgili öncelik planı seçilebilir. Her iki yol hazırsa kuyruk/high eşiği oranları karşılaştırılır; eşitlikte mevcut plan korunur.
- Bir plan uygulandıktan sonra gözlemlenen değişim üzerinden en az 90 s geçmesi beklenir. Pending plan varsa yeni SWITCH istenmez. Her iki yol LOW olduğunda P0'a dönülebilir; diğer durumlarda mevcut plan korunur (hysteresis).
- Karar servisi planı doğrudan uygulamaz. Gateway komutu doğrular ve son fazdan yeni çevrimin ilk fazına geçişte uygular. Bu nedenle komut üretimi ve uygulama zamanı farklı olabilir.

```mermaid
flowchart TD
    A[Pencere metrikleri] --> B{Fixed veya warmup?}
    B -->|Evet| K[KEEP P0]
    B -->|Hayır| C[Yoğunluk sınıfları ve HIGH sayaçları]
    C --> D{Pending plan var mı veya dwell süresi dolmadı mı?}
    D -->|Evet| H[KEEP mevcut plan]
    D -->|Hayır| E{En az iki ardışık HIGH pencere var mı?}
    E -->|Evet| F[Ana veya yan yol önceliğini belirle]
    F --> G[P1 veya P2; eşitlikte mevcut plan]
    E -->|Hayır| L{İki yol da LOW mu?}
    L -->|Evet| J[P0 seç]
    L -->|Hayır| H
    G --> N{Hedef mevcut plandan farklı mı?}
    J --> N
    N -->|Hayır| H
    N -->|Evet| T[SWITCH komutu]
    T --> U[Gateway: güvenli çevrim sınırında uygula]
```

## 7. Ölçüm ve lockstep protokolü

Gateway her simülasyon saniyesinde 19 şeridin araç sayısı, kuyruk, bekleme, hız, doluluk ve aktif/bekleyen plan bilgilerini toplar. Her 10 saniyede kavşak başına bir `window_end` mesajı yayımlar. J1 için pencere başına 70, J2 ve J3 için 60'ar ölçüm beklenir; toplam 190 ölçüm ve 3 marker bulunur.

Lockstep modunda Gateway marker dahil mesajları teslim eder ve her kavşak için ilgili pencerenin KEEP/SWITCH komutunu bekler. Fixed koşular da KEEP komutu bekler. Üç karar tamamlandığında simülasyon ilerler; SWITCH uygulamasının gerçekleşmesi için ayrıca pencere durdurulmaz. Bekleyen geçiş sonraki uygun çevrim sınırında gerçekleştirilir. Timeout veya geçersiz kontrol akışı final koşusunun geçersiz sayılmasına yol açabilir. Yinelenen/eski komutlar kontrol edilir.

`--open-loop` yalnızca fixed geliştirme ve teşhis koşuları içindir; final karşılaştırmasına alınmaz. Simülasyon zamanı ile UTC duvar saati ayrıdır. Uygulama olayındaki zaman zinciri, Nesli'nin uçtan uca gecikme ölçümüne temel sağlar. Gerçek zaman gecikmesi ile simülasyon saniyesi cinsinden güvenli geçiş beklemesi birbirine karıştırılmamalıdır.

```mermaid
sequenceDiagram
    participant G as SUMO Gateway
    participant K as Kafka
    participant S as Spark
    participant D as Decision Service
    participant W as ClickHouse Writer
    G->>K: Her saniye şerit ölçümleri
    G->>K: 10 saniyede window_end
    K->>S: traffic.raw
    S->>S: Doğrulama ve pencere metrikleri
    S->>K: traffic.metrics ve traffic.performance
    K->>D: traffic.metrics
    D->>K: traffic.commands
    K->>G: KEEP veya SWITCH
    Note over G: Tüm kavşak kararları gelince simülasyon ilerler
    opt Güvenli çevrim sınırında SWITCH
        G->>G: Sinyal planını uygula
    end
    G->>K: traffic.events
    K->>W: Metrikler, komutlar, olaylar, performans
    W->>W: ClickHouse tablolarına yaz
```

## 8. Kurulum ve çalıştırma

Git, Python 3.12 ve Docker Compose v2 (Linux container motoru) gereklidir. İlk kurulumda imajlar ve Spark bağımlılıkları için internet gerekir. Docker koşularında ayrıca Windows SUMO kurulumu gerekmez. Yerel GUI için bölüm 3 uygulanmalıdır.

```powershell
git clone https://github.com/bersudemir/adaptive-traffic-control-yazlab1.git
cd adaptive-traffic-control-yazlab1
py -3.12 -m venv .venv
docker compose -f infra/compose.yaml --profile simulation build
docker compose -f infra/compose.yaml up -d --no-build
```

`simulation` profili Gateway imajını oluşturur; normal `up` komutu altyapıyı başlatır. Gateway her koşuda ayrı başlatılır. İlk açılışta Spark paket indirmeleri zaman alabilir.

```powershell
docker compose -f infra/compose.yaml ps -a
docker compose -f infra/compose.yaml logs --tail 50 spark decision-service clickhouse-writer
```

Kafka ve ClickHouse healthy, kafka-init Exit 0, Spark streaming hazır, Decision Service `[READY]` ve Writer `[STARTED]` olmalıdır. Sadece container'ın Running olması tüketici hazırlığını garanti etmez.

### 8.1 Tek komutla başlatma seçeneği (deneysel)

Gateway dahil sekiz Compose servisini varsayılan Gateway parametreleriyle başlatmak için:

```powershell
docker compose -f infra/compose.yaml --profile simulation up --build
```

Bu seçenek Compose tanımında desteklenir; temiz ortamda uçtan uca çalışması henüz doğrulanmamıştır. Spark ve Decision Service için `service_started` bağımlılığı tüketici hazırlığını garanti etmez. İlk açılışta paket indirme veya tüketici hazırlığı nedeniyle timeout oluşabilir. Final deneyleri için yukarıdaki aşamalı kurulum ve aşağıdaki tek koşu komutu tercih edilir. Aynı anda iki Gateway başlatılmamalıdır.

Yalnızca altyapıyı tek komutla oluşturup başlatmak için:

```powershell
docker compose -f infra/compose.yaml up -d --build
```

Bu komut Gateway imajını oluşturmaz; ilk kurulumda `--profile simulation build` adımı ayrıca gereklidir.

### 8.2 Tek koşu (Docker)

```powershell
docker compose -f infra/compose.yaml --profile simulation run --rm --no-deps -T sumo-gateway --scenario S1 --control-mode fixed --seed 42 --duration 1800 --kafka-environment docker
```

Adaptif koşu için `--control-mode adaptive` kullanılır. Aynı anda yalnızca bir Gateway çalıştırılmalıdır. `--no-deps` nedeniyle altyapının önceden hazır olması gerekir. Kısa teşhis için süre 30 saniye yapılabilir; bu koşu final karşılaştırmasına dahil edilmez.

### 8.3 SUMO-GUI (Windows)

Bölüm 3'teki yerel bağımlılıklar ve SUMO_HOME ayarından sonra, Docker altyapısı hazırken:

```powershell
.\.venv\Scripts\python.exe -m services.sumo_gateway.main --scenario S1 --control-mode fixed --seed 42 --duration 1800 --kafka-environment windows --gui
```

`--scenario S2` veya `S3` ve `--control-mode adaptive` ile diğer durumlar gösterilebilir. GUI görsel inceleme içindir; final deneyleri GUI olmadan yürütülür. S3 şerit kapanması Gateway tarafından uygulanır; yalnızca SUMO-GUI ile sumocfg açılması bu olayı çalıştırmaz. `--open-loop` yalnızca fixed teşhis koşularında kullanılabilir.

### 8.4 Grafana ve veri saklama

Grafana: http://localhost:3000 (ilk yerel giriş: `admin` / `admin`). Traffic Control klasöründeki Traffic Metrics, Signal Control, System Performance ve Scenario Comparison dashboard'ları kullanılır. Pilot ve final koşuları `run_id` ile ayrılmalıdır. ClickHouse `traffic` veritabanında `junction_metrics`, `approach_metrics`, `control_commands`, `control_events`, `system_performance` tabloları bulunur. Yerel HTTP portu 8123, native port 9000; Kafka portu 9092'dir. Bu kimlik bilgileri ve portlar yerel geliştirme içindir, üretim güvenliği sağlamaz.

```powershell
docker compose -f infra/compose.yaml exec -T clickhouse clickhouse-client --user traffic_user --password traffic_password --query "SELECT 1"
```

Deneyler tamamlandıktan sonra servisleri durdurmak için:

```powershell
docker compose -f infra/compose.yaml down
```

`down -v` kullanılmamalıdır; kalıcı Kafka, Spark ve ClickHouse verilerini silebilir. Spark checkpoint ve pencere durumu birlikte korunmalıdır.

### Testler ve doğrulama

Testler `tests/` altında bağımsız kontrol betikleri olarak tutulur. Aşağıdaki komutlar proje kökünde, bölüm 3 bağımlılıkları kurulduktan sonra çalıştırılır. Aşağıdaki dört test 24 Aralık 2026 tarihinde yeniden çalıştırılmış ve başarılı sonuç vermiştir.

```powershell
.\.venv\Scripts\python.exe tests/check_contracts.py
.\.venv\Scripts\python.exe tests/check_density.py
.\.venv\Scripts\python.exe tests/check_decision.py
.\.venv\Scripts\python.exe tests/check_experiment_comparison.py
```

| Kontrol alanı | Betikler |
|---|---|
| Ağ, şerit, bağlantı ve rotalar | `check_connections.py`, `check_lanes.py`, `check_main_routes.py`, `check_side_routes.py`, `check_route.py` |
| Senaryo ve simülasyon | `check_scenarios.py`, `check_simulation.py`, `check_traffic_lights.py` |
| Planlar ve güvenli kontrol | `check_signal_plans.py`, `check_signal_control.py`, `check_fixed_control.py`, `check_control_failures.py` |
| Gateway ve Kafka | `check_gateway.py`, `check_kafka_gateway.py`, `check_kafka_decision.py`, `check_kafka_control.py` |
| Sözleşme, yoğunluk, karar, karşılaştırma | Yukarıdaki dört komut |

SUMO testleri yerel SUMO ve TraCI, Kafka entegrasyon testleri çalışan Kafka ve uygun test ortamı gerektirir. Canlı final veri ortamında sentetik Kafka testleri çalıştırılmamalıdır. `spark/` altında ayrıca `smoke_test.py`, `kafka_read_test.py`, `json_parse_test.py` ve `message_type_test.py` bulunur; bunlar geliştirme kontrolleridir. `calibrate_thresholds.py` kalibrasyon aracıdır, final eşiklerini değiştirmek için çalıştırılmamalıdır. Güncel doğrulama sonuçları aşağıda verilmiştir; diğer betiklerin tamamı bu tarihte yeniden çalıştırılmamıştır.

#### Güncel test sonuçları (24 Aralık 2026)

| Test | Sonuç |
|---|---:|
| [Mesaj sözleşmeleri](tests/check_contracts.py) | 20/20 |
| [Yoğunluk eşikleri](tests/check_density.py) | 6/6 |
| [Karar algoritması](tests/check_decision.py) | 15/15 |
| [Deney karşılaştırması](tests/check_experiment_comparison.py) | 7/7 |
| Toplam | 48/48 |

[check_signal_plans.py](tests/check_signal_plans.py) ile J1, J2 ve J3 temel programlarının sırasıyla 6, 4 ve 4 fazdan oluştuğu ve 90 saniyelik çevrimleri doğrulandı. [check_scenarios.py](tests/check_scenarios.py) ile üç pilot senaryo tamamlandı; S3 şeridinin 600. saniyede kapanması ve 1200. saniyede açılması doğrulandı. Üç pilotta teleport sayısı sıfırdı. Bu pilotlar final karşılaştırmasına dahil değildir.

#### İki geliştirme bilgisayarında uçtan uca doğrulama

| Kontrol | Gözlenen sonuç |
|---|---|
| Bersu, S1 fixed, seed 42, 30 s | Geçerli lockstep; 570 şerit ölçümü, 9 marker, 9 tamamlanmış pencere |
| Bersu, 24 Aralık S1 fixed, seed 42, 30 s | Geçerli lockstep; 570 ölçüm, 9 marker, 9 olay, 588 Kafka teslimatı |
| Bersu, S2 adaptive, seed 42, 600 s | Geçerli lockstep; 180 pencere, 4 uygulanan plan değişimi |
| Neslihan, final batch | 18/18 geçerli koşu, 9.720 tamamlanmış pencere |

24 Aralık kontrolünde ana altyapı `docker compose -f infra/compose.yaml up -d --no-build` ile başlatıldı; servisler hazır olduktan sonra ayrı Gateway koşusu başarıyla tamamlandı. Koşu kimliği: `3c3a0303-840a-4a31-ac26-184b37e8b3d8`. Pilotlar final istatistiklerine dahil değildir. 600 saniyelik S2 pilotu yüksek talep dönemini bütünüyle kapsamaz. İki bilgisayarda çalışma, ayrı bir temiz kurulum kabul testinin tamamlandığı anlamına gelmez. İlk açılışta Writer bağlantı hatası görülmüş ve ClickHouse hazır olduktan sonra servis yeniden başlatılmıştır.

## 9. Deneysel tasarım ve performans ölçümleri

3 senaryo × 3 seed (42, 43, 44) × 2 kontrol modu = 18 final koşusu. Her koşu 1800 simülasyon saniyesi sürer; 300 s warmup sonrası 1500 s değerlendirme yapılır. Her koşuda altı trafik metriği hesaplanır.

| Metrik | Tanım | İstenen yön |
|---|---|---|
| `avg_queue_length` | 19 şeritte duran araç toplamının değerlendirme saniyeleri boyunca ortalaması | Azalma |
| `avg_waiting_time_s` | Uygun tamamlanmış yolculukların SUMO waitingTime ortalaması | Azalma |
| `avg_travel_time_s` | Uygun tamamlanmış yolculukların duration ortalaması | Azalma |
| `throughput` | Warmup sonrasında varış yapan araç sayısı | Artış |
| `mean_speed_mps` | Uygun tamamlanmış yolculukların toplam mesafesi / toplam süresi | Artış |
| `avg_stop_count` | Uygun tamamlanmış yolculuklarda araç başına waitingCount | Azalma |

Kuyruk ve throughput t > 300 s için hesaplanır. Tripinfo metrikleri warmup başlangıç sınırında veya sonrasında yola çıkıp koşu bitmeden tamamlanan, kaldırılmamış yolculukları kullanır. Throughput daha önce yola çıkmış araçları da içerebilir. Tamamlanmayan yolculuklar, kalan araçlar ve teleport sayısı ayrıca raporlanır; karşılaştırmada tamamlanmış yolculuk seçiminin oluşturabileceği yanlılık tartışılmalıdır. Ortalama hız araç hızlarının basit aritmetik ortalaması değil, toplam mesafe/toplam süre oranıdır.

Her senaryo ve metrik için üç fixed değeri ve üç adaptive değeri ayrı ayrı ortalanır. Azalması istenen metriklerde iyileşme = (fixed − adaptive) / fixed × 100; artması istenenlerde = (adaptive − fixed) / fixed × 100. Pozitif değer iyileşme, negatif değer kötüleşme gösterir. Fixed sıfırsa yüzde tanımsızdır ve CSV'de boş bırakılır. Üç senaryo × altı metrik = 18 karşılaştırma satırı; bu sayı 18 deney sayısından farklı bir hesaplamanın sonucudur.

Sistem metrikleri trafik metriklerinden ayrı değerlendirilir: Spark işleme gecikmesi, karar gecikmesi, KEEP ve SWITCH uçtan uca gecikmeleri, işlenen kayıt/saniye, kabul/ret/yinelenen kayıt sayıları ve tamamlanan/eksik pencereler. SWITCH gecikmesi uygulama olayıyla ilişkilendirilir; uygulanmayan komutlar tamamlanmış geçiş olarak sayılmaz. CPU ve RAM gözlemleri yardımcı sistem ölçümleridir.

## 10. Deney çalıştırma ve çıktı yönetimi

Planı görmek için (simülasyon çalıştırmaz):

```powershell
.\.venv\Scripts\python.exe scripts/run_experiments.py --dry-run
```

Gerçek final koşuları yalnızca Spark ve Decision Service hazırken:

```powershell
.\.venv\Scripts\python.exe -u scripts/run_experiments.py
```

Program sonunda yazdırılan manifest yolu ile:

```powershell
.\.venv\Scripts\python.exe scripts/compare_experiments.py --manifest "experiments/results/batches/BATCH_ID/manifest.json"
```

`BATCH_ID` gerçek kimlikle değiştirilir. Çalıştırıcı Docker Compose üzerinden her koşu için ayrı SUMO Gateway container başlatır. Host üzerinde Python ve Docker yeterlidir. Final koşuları sırayla yürütülür. Deneyler boyunca Docker motoru ve deney terminali açık kalmalı, bilgisayar uyku moduna geçmemelidir. Başka Gateway çalıştırılmamalıdır. Sonuçlar Git dışında saklandığı için manifest, loglar, snapshot ve ilgili RUN_ID klasörleri ayrıca yedeklenmelidir. Sistem performansı verileri deneylerin çalıştığı bilgisayardaki ClickHouse üzerinden alınmalıdır.

```text
experiments/results/
  RUN_ID/
    result.json
    tripinfo.xml
    summary.xml
  batches/
    BATCH_ID/
      manifest.json
      config_snapshot/
      logs/
      comparison.csv
```

`result.json` tek koşunun sonuçlarını; `manifest.json` deney grubunun ayarlarını, run kimliklerini, durumlarını ve log yollarını; `comparison.csv` özet karşılaştırmayı saklar. Manifest ayrıca beş ortak yapılandırma dosyasının kopyasını, simülasyon dosyalarının SHA-256 özetlerini ve Git commit/dirty bilgisini kaydedecek şekilde geliştirilmiştir. Snapshot fonksiyonu bağımsız doğrulanmıştır. Final batch karşılaştırma betiğiyle doğrulandı. Hash kaydı dosyaları dondurmaz; final koşuları sırasında yapılandırma ve kod değiştirilmemelidir. Başarısız, eksik, yinelenen veya open-loop koşular final karşılaştırmasına alınmaz. Batch başarısız olursa yeni batch ile yeniden çalışma mevcut yaklaşımdır.

## 11. Final deney sonuçları

- Batch: `41ad797a-701a-45aa-9cd5-aa8dfb7f57bf`
- Deney kaynak kodu: `4d9b0e4`
- Geçerli koşu: 18/18 (9 fixed, 9 adaptive)

### Trafik performansı

Her satır üç seed ortalamasıdır. Negatif yüzde, adaptif kontrolün kötüleştiğini gösterir.

| Senaryo | Metrik | Fixed | Adaptive | İyileşme (%) |
|---|---|---:|---:|---:|
| S1 | Ortalama kuyruk (araç) | 13.975 | 16.439 | -17.634 |
| S1 | Bekleme (s) | 28.507 | 34.133 | -19.737 |
| S1 | Seyahat (s) | 75.278 | 81.134 | -7.779 |
| S1 | Varış (araç) | 755 | 744.333 | -1.413 |
| S1 | Hız (m/s) | 6.868 | 6.288 | -8.44 |
| S1 | Duruş (araç başına) | 1.044 | 1.123 | -7.633 |
| S2 | Ortalama kuyruk (araç) | 17.361 | 20.262 | -16.71 |
| S2 | Bekleme (s) | 33.003 | 43.691 | -32.383 |
| S2 | Seyahat (s) | 85.675 | 97.1 | -13.336 |
| S2 | Varış (araç) | 870.333 | 846.667 | -2.719 |
| S2 | Hız (m/s) | 6.772 | 5.854 | -13.56 |
| S2 | Duruş (araç başına) | 1.141 | 1.278 | -12.036 |
| S3 | Ortalama kuyruk (araç) | 14.904 | 17.187 | -15.323 |
| S3 | Bekleme (s) | 30.827 | 36.111 | -17.14 |
| S3 | Seyahat (s) | 78.029 | 83.754 | -7.337 |
| S3 | Varış (araç) | 755 | 750.667 | -0.574 |
| S3 | Hız (m/s) | 6.626 | 6.141 | -7.31 |
| S3 | Duruş (araç başına) | 1.093 | 1.143 | -4.543 |

Üç senaryoda da altı metriğin tamamında adaptif kontrol daha kötü sonuç verdi. En belirgin fark S2 bekleme süresinde görüldü (%32,383 artış). Bu sonuç, seçilen eşik ve planların mevcut trafik talebi için yeterli olmadığını gösteriyor. Güvenli geçiş beklemesi, faza bağlı kuyruk değişimleri ve kavşakların bağımsız karar vermesi olası etkenlerdir; bunların ayrı ayrı etkisi ölçülmedi.

### Kavşak düzeyinde değerlendirme

Warmup sonrasındaki yaklaşım kayıtlarına göre J3 ana yol ortalama kuyruğu S1’de 1,655’ten 3,866’ya, S2’de 2,726’dan 4,894’e, S3’te 2,553’ten 4,177’ye yükselmiştir (fixed → adaptive, araç). Buna karşılık J1 yan yol ortalama kuyruğu üç senaryoda da azalmıştır. Yerel iyileşmenin ağ genelinde iyileşme sağlamadığı görülmektedir. Bu gözlem tek başına nedensellik kanıtı değildir.

### Sistem performansı

| Ölçüm | Sonuç |
|---|---:|
| Spark micro-batch sayısı | 6.461 |
| Giriş / kabul edilen kayıt | 625.320 / 625.320 |
| Reddedilen / yinelenen kayıt | 0 / 0 |
| Tamamlanan / eksik pencere | 9.720 / 0 |
| Ortalama batch işleme süresi | 5.917,47 ms |
| P95 batch işleme süresi | 8.936,75 ms |
| Toplam kayıt / toplam batch işleme süresi | 16,36 kayıt/s |
| KEEP kararları | 9.518 |
| Kabul edilen / uygulanan SWITCH | 202 / 194 |
| Koşu sonunda uygulanamayan SWITCH | 8 |

| Senaryo | Uygulanan SWITCH | Ortalama SWITCH uçtan uca (s) |
|---|---:|---:|
| S1 | 64 | 70,631 |
| S2 | 68 | 75,722 |
| S3 | 62 | 73,272 |

KEEP yanıt gecikmesi yaklaşık 12 saniyedir; fiziksel plan değişimi değildir. SWITCH gecikmesi son kaynak ölçümünün üretiminden planın uygulanmasına kadar geçen UTC duvar saati süresidir. Güvenli çevrim sınırını bekleme de bu süreye dahildir. Batch throughput değeri bütün deneyin duvar saati throughput'u değildir.

### Doğrulama ve dashboard kullanımı

Yol ağı, dokuz sinyal programı, yoğunluk/karar kuralları, güvenli geçiş ve deney karşılaştırma betikleri hedefli testlerle kontrol edildi. Docker pilotları ve 18 final koşusu tamamlandı. Final batch verileri manifest ve ClickHouse CSV dışa aktarımlarıyla arşivlendi.

Grafana Traffic Metrics, Signal Control ve System Performance ekranlarında senaryo, mod, seed, run ID ve kavşak seçilebilir. Scenario Comparison ekranı tam 180 pencereli koşuları seed ve kavşak bazında karşılaştırır; warmup dahil pencere ortalamaları gösterir ve manifest bazında filtrelemez. Bu nedenle akademik final karşılaştırması için yukarıdaki `comparison.csv` sonuçları esas alınır. Aşağıdaki ekran görüntüleri tamamlanmış final koşularından alınmıştır. J1 ve J3 için ayrı Grafana ekran görüntüleri bu pakette bulunmamaktadır; üç kavşağın verileri arşivde mevcuttur.

### Deney kanıtları ve yeniden analiz

[Final manifest](docs/deney_sonuclari/manifest.json) · [Karşılaştırma CSV](docs/deney_sonuclari/comparison.csv) · [84 dosyalık deney arşivi](docs/deney_sonuclari/final_deney_arsivi.zip)

Arşiv 18 koşunun sonuç JSON ve XML dosyalarını, loglarını, yapılandırma kopyalarını ve beş ClickHouse CSV dışa aktarımını içerir. Manifest kaynak commit’i `4d9b0e49e8d9cbfa3dfa1d85d3d3570a1b5c2946`, `git_dirty=false` ve `status=complete` olarak kaydeder. Arşivdeki CSV kayıt sayıları: yaklaşım 38.880, kavşak 9.720, komut 9.720, olay 9.922, sistem performansı 6.461; toplam 74.703. Arşiv mevcut deney klasörünün üzerine açılmamalıdır. CSV dosyaları veritabanı olmadan incelenebilir; arşivi açmak Grafana veritabanını otomatik doldurmaz.

### Deney grafikleri

![Altı metriğin yüzdesel değişimi](docs/gorseller/yuzdesel_degisim.png)

Negatif değer kötüleşmedir. Grafik arşivdeki karşılaştırma CSV dosyasından üretilmiştir.

Her grafik üç seed ortalamasını gösterir.

- [Kuyruk](docs/gorseller/114_grafik_1.png)

- [Bekleme](docs/gorseller/116_grafik_2.png)

- [Seyahat süresi](docs/gorseller/118_grafik_3.png)

- [Throughput](docs/gorseller/120_grafik_4.png)

- [Hız](docs/gorseller/122_grafik_5.png)

- [Duruş sayısı](docs/gorseller/124_grafik_6.png)

### Grafana ekranları

Aşağıdaki ekranlar seçili koşu ve kavşak düzeyindedir; ağ geneli üç seed ortalamalarıyla karıştırılmamalıdır.

- [S3 J2 senaryo karşılaştırması](docs/gorseller/127_sekil_6.png)

- [S2 J2 trafik metrikleri](docs/gorseller/129_sekil_7.png)

- [S2 J2 doluluk ve yaklaşım kuyrukları](docs/gorseller/131_sekil_8.png)

- [S2 J2 aktif plan ve yoğunluk](docs/gorseller/133_sekil_9.png)

- [S2 J2 kontrol olayları](docs/gorseller/135_sekil_10.png)

- [S2 J2 gecikmeler](docs/gorseller/137_sekil_11.png)

- [S2 işlem hızı](docs/gorseller/139_sekil_12.png)

- [S2 pencere bütünlüğü](docs/gorseller/141_sekil_13.png)

[Mimari çizim](docs/gorseller/mimari.png) · [Sonuç özeti](docs/gorseller/sonuc_ozeti.png) · [Tüm görseller](docs/gorseller/) · [Akademik rapor](docs/Grup59_Akademik_Rapor.docx)

S2 / seed 42 / adaptive / J2 ekranında `run_id=b0d44560-10b8-4dcb-ba98-415ee034eb0a` seçilmiştir. 1630. simülasyon saniyesinde kabul edilen P0 → P1 komutu 1718. saniyede uygulanmıştır (88 simülasyon saniyesi). Bu süre UTC uçtan uca gecikmesinden farklıdır. Sistem performansı ekranındaki %100 pencere tamamlanma oranı, final batch toplamındaki 9.720/9.720 pencere ile tutarlıdır.

## 12. Sınırlılıklar

- Trafik talebi sentetiktir; gerçek trafik sayımlarıyla kalibrasyon yapılmamıştır.
- Eşikler ve üç önceden tanımlı plan global optimum garantisi vermez.
- Lockstep simülasyon zamanı ile duvar saati arasında fark oluşturur; sistem gerçek saha kontrolörü değildir.
- Farklı bir yol ağına uyarlama için ağ, rotalar, kavşak eşleştirmeleri, faz programları ve eşikler yeniden hazırlanmalıdır; ikinci bir ağda doğrulama yapılmamıştır.
- Kafka tek partition ve tek broker ile yerel prototip olarak çalışır.
- Deney betiği hata durumunda durur; otomatik resume desteği yoktur. Mevcut log ve sonuçlar korunmalıdır.

## 13. Kaynaklar ve ekip

- Harita verisi: © [OpenStreetMap contributors](https://www.openstreetmap.org/copyright).
- [SUMO ve TraCI](https://sumo.dlr.de/docs/), [Apache Kafka](https://kafka.apache.org/), [Apache Spark](https://spark.apache.org/), [ClickHouse](https://clickhouse.com/), [Grafana](https://grafana.com/), [Docker Compose](https://docs.docker.com/compose/).
- Python bağımlılıkları ilgili requirements dosyalarında sabitlenmiştir.

- Bersu Demir — 241307014
- Neslihan Suçin — 241307097
