"""traffic.raw'a sahte veri üretir (Spark ve karar servisi testleri için).
Kullanım: python tools/fake_raw_producer.py [saniye]
J1'in NS yönü yoğun, diğer yönler sakin üretilir."""
import json, sys, time, random
from confluent_kafka import Producer

DURATION = int(sys.argv[1]) if len(sys.argv) > 1 else 60
p = Producer({"bootstrap.servers": "localhost:9092"})
TLS = {"J1": "GS_cluster_1369372614_1369372642_1369372656_1369372678", "J3": "1295374310"}
seq = 0
for t in range(DURATION):
    for short, tls in TLS.items():
        for grp, appr in [("NS", "N"), ("EW", "E")]:
            for lane in range(2):
                busy = (short == "J1" and grp == "NS")
                q = random.randint(8, 16) if busy else random.randint(0, 4)
                m = {"run_id": "fake_seed1_adaptive", "seq": seq, "sim_time": float(t),
                     "produced_at": time.time(), "tls_id": tls, "approach": appr,
                     "approach_group": grp, "lane_id": f"{short}_{appr}_{lane}",
                     "queue": q, "waiting_time": q * 3.0,
                     "mean_speed": None if q == 0 else round(random.uniform(0.5, 8), 2),
                     "occupancy": round(q / 30, 3), "veh_count": q + 1, "current_program": "fixed"}
                p.produce("traffic.raw", key=tls, value=json.dumps(m))
                seq += 1
    p.flush()
    time.sleep(1)
print("gönderilen mesaj:", seq)