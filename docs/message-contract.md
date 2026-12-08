# AkilliKavsak Mesaj Sözleşmesi

Topic adlari `.env` icinde tanimlanir, key olarak `tls_id` kullanilir.
- `traffic.raw` (sumo-bridge -> Spark, ClickHouse): 1 sn adimda serit metrikleri
- `traffic.metrics` (Spark -> Karar servisi, ClickHouse): Pencere ozetleri
- `signal.commands` (Karar servisi -> sumo-bridge, ClickHouse): Plan komutlari
- `signal.applied` (sumo-bridge -> ClickHouse): Uygulama ve gecikme kaydi
- `system.stats` (Spark -> ClickHouse): Spark islenen kayit/sn bilgisi

## Genel Kurallar
- Mesajlar UTF-8 JSON'dur, alan adları `snake_case` yazılır.
- Kafka mesaj anahtarı (key): `tls_id` (aynı kavşağın mesajları aynı partition'a gider, sıra korunur).
- `produced_at`, `decided_at`, `applied_at`, `recorded_at`: gerçek saat, **Unix epoch saniye** (ondalıklı, ör. `1765012345.123`), Python'da `time.time()`.
- `sim_time`: simülasyon saati, saniye.
- Birimler: hız **m/s**, süre **saniye**, doluluk **0–1 arası oran**.
- `run_id` biçimi: `<senaryo>_seed<n>_<mod>` (ör. `surge_seed1_adaptive`). Senaryolar: `normal`, `surge`, `lane_closure`; mod: `fixed`, `adaptive`.
- Tüketiciler tanımadıkları alanları yok sayar. Yeni alan eklemek veya alan değiştirmek iki kişinin onaylayacağı bir PR ile yapılır.

## traffic.raw
Üreten: sumo-bridge · Sıklık: her simülasyon adımında (1 sn), kontrol edilen her giriş şeridi için 1 mesaj.

| Alan | Tip | Birim | Açıklama / SUMO kaynağı |
|---|---|---|---|
| `run_id` | string | – | Koşu kimliği |
| `seq` | int | – | Koşu içinde 0'dan artan sıra no (veri sürekliliği ölçümü için) |
| `sim_time` | float | s | `traci.simulation.getTime()` |
| `produced_at` | float | epoch s | Mesaj üretildiği an, `time.time()` |
| `tls_id` | string | – | SUMO trafik ışığı ID'si |
| `approach` | string | – | `N`, `S`, `E`, `W` (config'ten) |
| `approach_group` | string | – | `NS` veya `EW` (config'ten) |
| `lane_id` | string | – | SUMO şerit ID'si |
| `queue` | int | araç | Duran araç sayısı, `lane.getLastStepHaltingNumber` |
| `waiting_time` | float | s | Şeritteki araçların toplam bekleme süresi, `lane.getWaitingTime` |
| `mean_speed` | float \| null | m/s | `lane.getLastStepMeanSpeed`; **şerit boşsa `null`** (SUMO boş şeritte hız sınırını döndürür) |
| `occupancy` | float | 0–1 | `lane.getLastStepOccupancy`, gerekirse 0–1'e normalize edilir |
| `veh_count` | int | araç | `lane.getLastStepVehicleNumber` |
| `current_program` | string | – | Aktif plan, `trafficlight.getProgram` |

```json
{"run_id":"surge_seed1_adaptive","seq":18342,"sim_time":512.0,"produced_at":1765012345.123,
 "tls_id":"J2","approach":"N","approach_group":"NS","lane_id":"e12_0",
 "queue":14,"waiting_time":37.5,"mean_speed":1.8,"occupancy":0.46,"veh_count":15,
 "current_program":"fixed"}
```

## traffic.metrics
Üreten: Spark Structured Streaming · Sıklık: her pencere kaymasında (5 sn), her (run_id, tls_id, approach_group) için 1 mesaj.
Pencere: 10 sn uzunluk, 5 sn kayma (config/control.yaml). Olay zamanı olarak produced_at kullanılır.

| Alan | Tip | Birim | Açıklama / Spark hesabı |
|---|---|---|---|
| `run_id` | string | – | Koşu kimliği (gruplama anahtarı) |
| `tls_id` | string | – | Kavşak (gruplama anahtarı) |
| `approach_group` | string | – | NS / EW (gruplama anahtarı) |
| `window_start` | float | epoch s | Pencere başlangıcı |
| `window_end` | float | epoch s | Pencere bitişi |
| `avg_queue` | float | araç | Şerit başına ortalama kuyruk, avg(queue) |
| `max_queue` | int | araç | Penceredeki en uzun şerit kuyruğu, max(queue) |
| `avg_wait` | float | s | avg(waiting_time) |
| `avg_speed` | float \| null | m/s | avg(mean_speed); null (boş şerit) değerler ortalamaya katılmaz |
| `avg_occupancy` | float | 0–1 | avg(occupancy) |
| `records` | int | – | Penceredeki ham mesaj sayısı, count(*) |
| `max_produced_at` | float | epoch s | Penceredeki son ham verinin üretim anı, max(produced_at) (gecikme ölçümü için) |

Not: Kuyruk değerleri *şerit başına* ortalamadır. control.yaml'daki kuyruk eşikleri de şerit başına yorumlanır ve pilot koşularla kalibre edilir.

```json
{"run_id":"surge_seed1_adaptive","tls_id":"J2","approach_group":"NS",
 "window_start":1765012340.0,"window_end":1765012350.0,
 "avg_queue":13.2,"max_queue":16,"avg_wait":35.1,"avg_speed":2.1,"avg_occupancy":0.44,
 "records":120,"max_produced_at":1765012350.9}
 ```

## signal.commands
Üreten: Karar servisi · Sıklık: yalnızca plan değişikliği kararı verildiğinde (CONTROL_MODE=adaptive). fixed modda komut gönderilmez.

| Alan | Tip | Birim | Açıklama |
|---|---|---|---|
| `command_id` | string | – | Komut kimliği, uuid4().hex[:8] (signal.applied ile eşleştirme için) |
| `run_id` | string | – | Koşu kimliği |
| `tls_id` | string | – | Kavşak |
| `program_id` | string | – | Geçilecek plan: fixed, ns_priority, ew_priority |
| `previous_program` | string | – | Karar anındaki aktif plan |
| `approach_group` | string | – | Kararı tetikleyen yön grubu (NS/EW); fixed'e dönüşte de son grup |
| `level` | string | – | Tetikleyen seviye: LOW, MEDIUM, HIGH |
| `reason` | string | – | Okunabilir gerekçe, ör. NS HIGH x3, NS normal x3 -> fixed |
| `avg_queue` | float | araç | Kararı tetikleyen penceredeki değer |
| `avg_occupancy` | float | 0–1 | Kararı tetikleyen penceredeki değer |
| `window_end` | float | epoch s | Kararı tetikleyen pencerenin bitişi |
| `max_produced_at` | float | epoch s | traffic.metrics'ten kopyalanır |
| `decided_at` | float | epoch s | Kararın verildiği an, time.time() |

```json
{"command_id":"9f1c2e7a","run_id":"surge_seed1_adaptive","tls_id":"J2",
 "program_id":"ns_priority","previous_program":"fixed","approach_group":"NS","level":"HIGH",
 "reason":"NS HIGH x3","avg_queue":13.2,"avg_occupancy":0.44,
 "window_end":1765012350.0,"max_produced_at":1765012350.9,"decided_at":1765012352.0}
 ```

## signal.applied
Üreten: sumo-bridge · Sıklık: her `signal.commands` mesajı işlendiğinde 1 mesaj.

| Alan | Tip | Birim | Açıklama |
|---|---|---|---|
| `command_id` | string | – | İşlenen komutun ID'si (`signal.commands`'tan kopyalanır) |
| `run_id`, `tls_id`, `program_id` | string | – | Komuttan kopyalanır |
| `previous_program` | string | – | Uygulamadan önceki plan |
| `status` | string | – | `applied` (uygulandı) veya `skipped` (zaten o plandaydı / geçersiz plan) |
| `max_produced_at` | float | epoch s | Kararı tetikleyen penceredeki son ham verinin üretim anı (komuttan) |
| `decided_at` | float | epoch s | Kararın verildiği an (komuttan) |
| `applied_at` | float | epoch s | `setProgram` çağrıldığı an, `time.time()` |
| `sim_time` | float | s | Uygulandığı simülasyon saati |

Gecikmeler ClickHouse'ta hesaplanır:
uçtan uca = `applied_at − max_produced_at`, analiz = `decided_at − max_produced_at`, uygulama = `applied_at − decided_at`.

```json
{"command_id":"9f1c2e7a","run_id":"surge_seed1_adaptive","tls_id":"J2","program_id":"ns_priority",
 "previous_program":"fixed","status":"applied","max_produced_at":1765012350.9,
 "decided_at":1765012352.0,"applied_at":1765012352.3,"sim_time":540.0}
```

## system.stats
Üreten: Spark (her mikro-batch sonunda query.lastProgress bilgisinden) · Sıklık: her mikro-batch'te 1 mesaj.

| Alan | Tip | Birim | Açıklama / Spark kaynağı |
|---|---|---|---|
| `run_id` | string | – | Koşu kimliği (env'den) |
| `batch_id` | int | – | batchId |
| `num_input_rows` | int | kayıt | numInputRows |
| `input_rows_per_second` | float | kayıt/s | inputRowsPerSecond |
| `processed_rows_per_second` | float | kayıt/s | processedRowsPerSecond (raporda "işlenen kayıt/saniye") |
| `batch_duration_ms` | int | ms | durationMs.triggerExecution |
| `recorded_at` | float | epoch s | Kaydedildiği an, time.time() |

```json
{"run_id":"surge_seed1_adaptive","batch_id":42,"num_input_rows":180,
 "input_rows_per_second":36.0,"processed_rows_per_second":350.0,
 "batch_duration_ms":514,"recorded_at":1765012352.5}
 ```