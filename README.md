# Gerçek Zamanlı Büyük Veri Tabanlı Adaptif Trafik Sinyal Kontrol Sistemi

**Yazılım Geliştirme – I | Proje II | Bersu ve Nesli**  
**Ortak teknik dokümantasyon — 23 Aralık 2026**

> Sistem entegrasyonu tamamlanmış, fixed ve adaptive pilot koşuları doğrulanmıştır. Final deneyleri yürütülmektedir; nihai karşılaştırma sonuçları henüz mevcut değildir.

## 1. Amaç ve kapsam

Projenin amacı, gerçek bir kentsel yol ağında trafik ölçümlerinden yararlanarak önceden tanımlanmış sinyal planlarını eşik tabanlı biçimde seçmek ve sabit zamanlı kontrol ile adaptif kontrolün performansını karşılaştırmaktır. Analiz, karar üretimi ve sinyal uygulama ayrı servis sorumluluklarıdır. Sistem bir simülasyon prototipidir; gerçek trafik ışıklarına bağlanmaz.

Denizli'de Ulus Caddesi üzerindeki OpenStreetMap kaynaklı üç bağlantılı kavşak kullanılır:

| Kavşak | Konum | Faz sayısı | İzlenen giriş şeridi |
|---|---|---:|---:|
| J1 | Ulus – Çamlık | 6 | 7 |
| J2 | Ulus – Doğan Demircioğlu | 4 | 6 |
| J3 | Ulus – Bursa | 4 | 6 |

Toplam 19 giriş şeridi izlenir. Ağ ve kavşak eşleştirmeleri `simulation/network/` ve `shared/config/junctions.json` içinde tutulur. Nihai raporda harita kesiti, OSM kaynak atfı ve konum bilgileri ayrıca gösterilecektir.

## 2. Mimari ve görev paylaşımı

```mermaid
flowchart LR
    S[SUMO / TraCI] --> G[SUMO Gateway]
    G -->|traffic.raw| K[Kafka]
    K --> SP[Spark Structured Streaming]
    SP -->|traffic.metrics| D[Kafka / Decision Service]
    D -->|traffic.commands| G
    G -->|Sinyal planı| S
    G -->|traffic.events| W[Kafka / Data Writer]
    SP -->|traffic.metrics / traffic.performance| W
    D -->|traffic.commands| W
    W --> C[ClickHouse]
    C --> F[Grafana]
```

Bu şema bütünleşik servis mimarisini gösterir. Kafka üzerinden ölçüm, analiz, karar ve uygulama döngüsü gerçek SUMO pilot koşularında doğrulanmıştır.

- Bersu: SUMO ağı, trafik senaryoları, TraCI ölçümleri, Kafka üretici/tüketici, karar politikası, güvenli plan uygulama ve trafik deneyleri.
- Nesli: Kafka altyapısı, Spark pencere analizi, ClickHouse, Grafana, sistem performans ölçümü ve ortak Compose entegrasyonu.

| Topic | Üreten | Tüketen | İçerik |
|---|---|---|---|
| `traffic.raw` | Gateway | Spark | Şerit ölçümleri ve pencere sonu mesajları |
| `traffic.metrics` | Spark | Decision Service, veri kayıt katmanı | Kavşak/yaklaşım metrikleri |
| `traffic.commands` | Decision Service | Gateway, veri kayıt katmanı | KEEP / SWITCH kararları |
| `traffic.events` | Gateway | Veri kayıt katmanı | Kabul, uygulama, ret, timeout ve diğer kontrol olayları |
| `traffic.performance` | Spark | Veri kayıt katmanı | İşleme süresi, kayıt sayıları ve pencere bütünlüğü |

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

Eşikler pilot kalibrasyonla belirlenmiş olup global optimum oldukları iddia edilmez. Final deneylerinde aynı eşikler korunmalıdır.

- Fixed mod her zaman P0 kullanır. Adaptive mod da ilk 300 s P0 kullanır; warmup pencereleri HIGH sayaçlarına katılmaz.
- Adaptive modda art arda iki HIGH pencere oluştuğunda ilgili öncelik planı seçilebilir. Her iki yol hazırsa kuyruk/high eşiği oranları karşılaştırılır; eşitlikte mevcut plan korunur.
- Bir plan uygulandıktan sonra gözlemlenen değişim üzerinden en az 90 s geçmesi beklenir. Pending plan varsa yeni SWITCH istenmez. Her iki yol LOW olduğunda P0'a dönülebilir; diğer durumlarda mevcut plan korunur (hysteresis).
- Karar servisi planı doğrudan uygulamaz. Gateway komutu doğrular ve son fazdan yeni çevrimin ilk fazına geçişte uygular. Bu nedenle komut üretimi ve uygulama zamanı farklı olabilir.

## 7. Ölçüm ve lockstep protokolü

Gateway her simülasyon saniyesinde 19 şeridin araç sayısı, kuyruk, bekleme, hız, doluluk ve aktif/bekleyen plan bilgilerini toplar. Her 10 saniyede kavşak başına bir `window_end` mesajı yayımlar. J1 için pencere başına 70, J2 ve J3 için 60'ar ölçüm beklenir; toplam 190 ölçüm ve 3 marker bulunur.

Lockstep modunda Gateway marker dahil mesajları teslim eder ve her kavşak için ilgili pencerenin KEEP/SWITCH komutunu bekler. Fixed koşular da KEEP komutu bekler. Üç karar tamamlandığında simülasyon ilerler; SWITCH uygulamasının gerçekleşmesi için ayrıca pencere durdurulmaz. Bekleyen geçiş sonraki uygun çevrim sınırında gerçekleştirilir. Timeout veya geçersiz kontrol akışı final koşusunun geçersiz sayılmasına yol açabilir. Yinelenen/eski komutlar kontrol edilir.

`--open-loop` yalnızca fixed geliştirme ve teşhis koşuları içindir; final karşılaştırmasına alınmaz. Simülasyon zamanı ile UTC duvar saati ayrıdır. Uygulama olayındaki zaman zinciri, Nesli'nin uçtan uca gecikme ölçümüne temel sağlar. Gerçek zaman gecikmesi ile simülasyon saniyesi cinsinden güvenli geçiş beklemesi birbirine karıştırılmamalıdır.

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

### 8.1 Tek komutla başlatma seçeneği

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

`result.json` tek koşunun sonuçlarını; `manifest.json` deney grubunun ayarlarını, run kimliklerini, durumlarını ve log yollarını; `comparison.csv` özet karşılaştırmayı saklar. Manifest ayrıca beş ortak yapılandırma dosyasının kopyasını, simülasyon dosyalarının SHA-256 özetlerini ve Git commit/dirty bilgisini kaydedecek şekilde geliştirilmiştir. Snapshot fonksiyonu bağımsız doğrulanmıştır. Final batch doğrulaması deneyler tamamlandığında yapılacaktır. Hash kaydı dosyaları dondurmaz; final koşuları sırasında yapılandırma ve kod değiştirilmemelidir. Başarısız, eksik, yinelenen veya open-loop koşular final karşılaştırmasına alınmaz. Batch başarısız olursa yeni batch ile yeniden çalışma mevcut yaklaşımdır.

## 11. Doğrulama durumu ve final sonuçları

| Kontrol | Durum |
|---|---|
| Yol ağı, senaryolar ve 9 sinyal programı | Bağımsız kontroller başarılı |
| Yoğunluk ve karar politikası | 15/15 karar testi başarılı |
| Güvenli plan geçişi | 3/3 hedefli kontrol başarılı |
| Gerçek Docker fixed pilot (S1, 30 s) | 570 ölçüm, 9 marker, 9 kontrol olayı; geçerli koşu |
| Gerçek Docker adaptive pilot (S2, 600 s) | 11400 ölçüm, 180 marker, 185 kontrol olayı; 4 plan değişimi uygulandı |
| ClickHouse ve Grafana | Gerçek pilot verileriyle doğrulandı |
| Deney planı | 18 kombinasyon dry-run ile doğrulandı |
| Tek komutla Gateway dahil başlatma | Son doğrulama bekleniyor |
| Final deney grubu | Devam ediyor |

Pilot sonuçları final iyileşme oranı değildir. S2 kısa pilotu 600. saniyede sona erdiği için yüksek talep dönemini değerlendirmez.

Final sonuçları tamamlandığında bu bölüme üç senaryo için fixed/adaptive ortalamaları, yüzde değişimler, trafik ve sistem grafikleri, veri bütünlüğü ve sınırlılıklar eklenecektir. Final dashboard karşılaştırmalarında yalnızca manifestteki geçerli koşular kullanılacaktır.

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
- Ders: Yazılım Geliştirme Laboratuvarı I, Proje II, 2026–2027 güz dönemi.
- Ekip: Bersu ve Nesli. Görev paylaşımı bölüm 2'de açıklanmıştır.
- Final deneyleri için kaynak kod referansı: `4d9b0e4`.
