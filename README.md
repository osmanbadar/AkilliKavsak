# AkilliKavsak

Gerçek zamanlı büyük veri tabanlı adaptif trafik sinyal kontrol sistemi.
SUMO ile simüle edilen gerçek bir yol ağından alınan veriler Kafka üzerinden
Spark Structured Streaming ile pencere tabanlı olarak işlenir; ayrı bir karar
servisi eşik kurallarına göre sinyal planını seçer ve TraCI ile SUMO'ya geri uygular.
Sonuçlar ClickHouse'ta saklanır ve Grafana'da izlenir.

## Klasör Yapısı
| Klasör | İçerik |
|---|---|
| `config/` | Eşikler, pencere ayarları, kavşak listesi (`control.yaml`) |
| `sumo/network/` | OpenStreetMap'ten üretilen SUMO ağı |
| `sumo/plans/` | Sinyal planları (sabit ve adaptif programlar) |
| `sumo/scenarios/` | Senaryo ve seed bazlı rota dosyaları |
| `services/sumo-bridge/` | TraCI ↔ Kafka köprüsü (veri üretimi ve plan uygulama) |
| `services/spark-streaming/` | Spark Structured Streaming analiz işi |
| `services/decision-service/` | Eşik tabanlı karar servisi |
| `clickhouse/` | Veritabanı şeması ve ayarları |
| `grafana/provisioning/` | Dashboard ve veri kaynağı tanımları |
| `experiments/` | Deney çalıştırma ve analiz scriptleri |
| `docs/` | Mesaj sözleşmesi, mimari çizimler, rapor |

## Kafka Topic'leri
| Topic | Üreten → Tüketen |
|---|---|
| `traffic.raw` | sumo-bridge → Spark, ClickHouse |
| `traffic.metrics` | Spark → Karar servisi, ClickHouse |
| `signal.commands` | Karar servisi → sumo-bridge, ClickHouse |
| `signal.applied` | sumo-bridge → ClickHouse |
| `system.stats` | Spark → ClickHouse |

Ayrıntılar: [`docs/message-contract.md`](docs/message-contract.md)

## Çalıştırma

Gereksinim: Docker Desktop. Docker'a en az 5 GB bellek ayrılması önerilir.

```bash
cp .env.example .env
docker compose up -d --build
```

Bu komut bütün servisleri açar ve SUMO'da bir **demo simülasyonu** başlatır: pilot seed 99, `surge` senaryosu, adaptif kontrol. İlk kurulumda imajlar indirileceği için birkaç dakika sürebilir. Demo yaklaşık 20 dakika sürer ve bitince `sumo-bridge` konteyneri kendiliğinden kapanır.

| Servis | Adres |
|---|---|
| Grafana | http://localhost:3000 |
| ClickHouse | http://localhost:8123 |
| Kafka (bilgisayardan) | localhost:9092 |

Simülasyonu izlemek için:

```bash
docker compose logs -f sumo-bridge
```

Birkaç dakika sonra `[komut] ... fixed -> ns_priority: applied` gibi satırlar görünür: karar servisi yoğunluğu fark edip sinyal planını değiştirmiştir. Aynı değişiklikler Grafana'da da izlenebilir.

Demoyu yeniden başlatmak için `docker compose up -d`, sistemi kapatmak için `docker compose down` yeterlidir. `docker compose down -v` ClickHouse verilerini de siler.

## Deneyleri Yeniden Çalıştırma

Deneyler bilgisayarda çalışan bir Python betiğiyle yönetilir. Kafka, Spark, ClickHouse ve karar servisi Docker'da kalır, SUMO pip paketiyle kurulur.

```bash
python3 -m venv .venv    # Python 3.11 veya üstü olmalı (macOS'ta python3.11 yazın)
source .venv/bin/activate
pip install -r services/sumo-bridge/requirements.txt
docker compose up -d --build
```

18 final koşu (3 senaryo × 2 mod × 3 seed):

```bash
python experiments/run_all.py --dry-run    # yapılacak koşuları listeler
python experiments/run_all.py              # yaklaşık 6 saat sürer
python experiments/collect.py              # sonuçları experiments/data/ altına toplar
```

- `run_all.py` her koşudan önce karar servisini doğru moda (`fixed` / `adaptive`) alır, koşudan sonra veri sürekliliğini ve koşu süresini denetler.
- Yarıda kesilirse (Ctrl+C) aynı komut kaldığı yerden devam eder. Biten koşular atlanır, yarım kalan koşu baştan yapılır.
- Bilgisayar koşu sırasında uyursa koşu geçersiz sayılır ve bir sonraki çalıştırmada tekrarlanır.
- Ham SUMO çıktıları `experiments/results/<run_id>/` klasörüne yazılır (Git'e eklenmez).

Seçenekler: `--scenarios surge`, `--seeds 99`, `--modes adaptive`, `--end 600` gibi. Örneğin yalnızca pilot: `python experiments/run_all.py --seeds 99`.

## Sonuç Dosyaları

18 final koşunun sonuçları `experiments/data/` altındadır:

| Dosya | İçerik |
|---|---|
| `runs.csv` | Koşu başına bir satır: ortalama bekleme, seyahat süresi, duruş sayısı, hız, throughput, kuyruk, toplam durma (araç·saat), ışınlanma, uygulanan komut, veri sürekliliği, Spark işleme hızı, uçtan uca gecikme |
| `junctions.csv` | Koşu × kavşak: ortalama ve en yüksek kuyruk, ortalama bekleme |
| `timeseries.csv` | Koşu başına 30 saniyede bir ağdaki ve duran araç sayısı |
| `latency.csv` | Uygulanan her komutun uçtan uca, analiz ve uygulama gecikmesi (ms) |

Kuyruk değerleri ışığa son 100 m'de ve talebin sürdüğü ilk 1800 saniyede ölçülür. Toplam durma ve tripinfo metrikleri bütün ağı ve koşunun tamamını kapsar.

### Analiz
Tabloları ve grafikleri yeniden üretmek için:
```
python3 -m venv .venv
source .venv/bin/activate
pip install -r experiments/requirements.txt
python experiments/analyze.py
```
Çıktılar `experiments/analysis/` altına yazılır:
| Dosya | İçerik |
|---|---|
| `ozet_tablo.md` | 8 metrik × 3 senaryo: seed ortalaması ± std ve yüzde iyileşme |
| `seed_bazinda_durma.md` | Toplam durmada seed bazında iyileşme |
| `sistem_metrikleri.md` | Uçtan uca gecikme, Spark kayıt/sn, veri sürekliliği |
| `durma_bar.png`, `bekleme_bar.png` | Senaryo bazında sabit ve adaptif karşılaştırması |
| `zaman_serisi_durma.png` | Zamana göre duran araç sayısı |
| `kavsak_kuyruk_surge.png` | surge senaryosunda kavşak bazında kuyruk |
| `gecikme_dagilimi.png` | Uçtan uca gecikme dağılımı |

Yüzde iyileşme pozitifse adaptif kontrol daha iyidir.

## Ağı, Planları ve Senaryoları Yeniden Üretme

Repodaki SUMO dosyaları hazırdır, bu adımlar yalnızca değiştirmek isteyenler içindir. Önce `SUMO_HOME` tanımlanır:

```bash
export SUMO_HOME=$(python -c "import sumo; print(sumo.SUMO_HOME)")
export PATH="$SUMO_HOME/bin:$PATH"
```

| Komut | Ne üretir |
|---|---|
| `./sumo/network/build_net.sh` | `map.osm`'den SUMO ağını (`net.net.xml`). `--download` ile harita OpenStreetMap'ten yeniden indirilir. |
| `python sumo/plans/make_plans.py` | Yön gruplarını (`approaches.json`) ve her kavşak için `fixed`, `ns_priority`, `ew_priority` planlarını (`plans.add.xml`) |
| `python sumo/scenarios/make_routes.py` | 4 seed için taban trafiği (`base_seed*.rou.xml`) ve senaryo dosyalarını |

## Yapılandırma

| Dosya | İçerik |
|---|---|
| `config/control.yaml` | Pencere boyu, eşikler (kuyruk, doluluk, hız), ardışık pencere sayıları, en kısa plan değişim aralığı, kontrol edilen kavşaklar |
| `.env` | Topic adları, bağlantı adresleri, Spark ayarları, demo simülasyonunun rota dosyaları ve seed'i, `STEP_DELAY` (1 simülasyon saniyesinin gerçek süresi) |

Başka bir ağda kullanmak için: yeni `net.net.xml` üretilir, `make_plans.py` çalıştırılır ve `control.yaml`'daki `intersections` listesine yeni kavşakların kimlikleri yazılır.

## Harita ve Veri Kaynağı
- Konum: İzmit, Kocaeli. Baç Kavşağı (Devlet Hastanesi) – Gazanfer Bilge Bulvarı – Cumhuriyet Bulvarı
- Yol verisi: © OpenStreetMap katkıcıları, ODbL lisansı (https://www.openstreetmap.org/copyright)
- Ağ üretimi: `./sumo/network/build_net.sh` (SUMO netconvert)
