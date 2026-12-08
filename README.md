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
```bash
cp .env.example .env
docker compose up -d
```
| Servis | Adres |
|---|---|
| Grafana | http://localhost:3000 |
| ClickHouse | http://localhost:8123 |
| Kafka (bilgisayardan) | localhost:9092 |

## Harita ve Veri Kaynağı
- Konum: İzmit, Kocaeli. Baç Kavşağı (Devlet Hastanesi) – Gazanfer Bilge Bulvarı – Cumhuriyet Bulvarı
- Yol verisi: © OpenStreetMap katkıcıları, ODbL lisansı (https://www.openstreetmap.org/copyright)
- Ağ üretimi: `./sumo/network/build_net.sh` (SUMO netconvert)