# AkilliKavsak Mesaj Sözleşmesi (Taslak)

Topic adlari `.env` icinde tanimlanir, key olarak `tls_id` kullanilir.
- `traffic.raw` (sumo-bridge -> Spark, ClickHouse): 1 sn adimda serit metrikleri
- `traffic.metrics` (Spark -> Karar servisi, ClickHouse): Pencere ozetleri
- `signal.commands` (Karar servisi -> sumo-bridge, ClickHouse): Plan komutlari
- `signal.applied` (sumo-bridge -> ClickHouse): Uygulama ve gecikme kaydi
- `system.stats` (Spark -> ClickHouse): Spark islenen kayit/sn bilgisi

## traffic.raw
{"run_id":"surge_seed1_adaptive","seq":18342,"sim_time":512.0,"produced_at":1765012345.123,"tls_id":"J2","approach":"N","approach_group":"NS","lane_id":"e12_0","queue":14,"waiting_time":37.5,"mean_speed":1.8,"occupancy":0.46,"veh_count":15,"current_program":"fixed"}

## traffic.metrics
{"run_id":"surge_seed1_adaptive","tls_id":"J2","approach_group":"NS","window_start":"2026-12-10T10:00:00Z","window_end":"2026-12-10T10:00:10Z","avg_queue":13.2,"max_queue":16,"avg_wait":35.1,"avg_speed":2.1,"avg_occupancy":0.44,"records":120,"max_produced_at":1765012350.9}

## signal.commands
{"run_id":"surge_seed1_adaptive","tls_id":"J2","program_id":"ns_priority","level":"HIGH","reason":"NS HIGH x3","max_produced_at":1765012350.9,"decided_at":1765012352.0}

## signal.applied
{"run_id":"surge_seed1_adaptive","tls_id":"J2","program_id":"ns_priority","level":"HIGH","reason":"NS HIGH x3","max_produced_at":1765012350.9,"decided_at":1765012352.0,"applied_at":1765012352.3,"sim_time":540.0}

## system.stats
{"run_id":"surge_seed1_adaptive","batch_id":42,"processed_rows_per_second":350.0,"recorded_at":1765012352.5}
