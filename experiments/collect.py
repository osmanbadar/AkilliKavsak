"""Koşu çıktılarını (SUMO dosyaları + ClickHouse) experiments/data/ altında CSV'lere toplar.

  runs.csv        koşu başına bir satır: trafik ve sistem metrikleri
  junctions.csv   koşu x kavşak: kuyruk ve bekleme
  timeseries.csv  koşu başına 30 sn'de bir ağdaki ve duran araç sayısı
  latency.csv     uygulanan her komutun gecikmesi (ms)

Kullanım (proje kökünden, servisler açıkken):
  python experiments/collect.py              # final koşular (seed 1, 2, 3)
  python experiments/collect.py --seeds 99   # pilot
"""
import argparse
import csv
import json
import os
import xml.etree.ElementTree as ET

import yaml

from run_all import MODES, RESULTS, ROOT, SCENARIOS, SEEDS, clickhouse, load_env

DATA = os.path.join(ROOT, "experiments", "data")
DEMAND_END = 1800     # araç girişinin bittiği an (sn); kuyruk ve throughput bu ana kadar ölçülür
SERIES_STEP = 30      # zaman serisi aralığı (sn)
WINDOW_SLIDE = 5      # Spark pencere kayması (sn)


def query(env, sql):
    """ClickHouse sorgusunun satırlarını sözlük listesi olarak döndürür."""
    out = clickhouse(env, sql + " FORMAT JSONEachRow")
    return [json.loads(line) for line in out.splitlines()]


def traffic_metrics(out_dir):
    """tripinfo.xml ve summary.xml'den koşunun trafik metriklerini ve zaman serisini çıkarır."""
    trips = [t.attrib for t in ET.parse(os.path.join(out_dir, "tripinfo.xml")).getroot().iter("tripinfo")]
    steps = [s.attrib for s in ET.parse(os.path.join(out_dir, "summary.xml")).getroot().iter("step")]

    def mean(key):
        return round(sum(float(t[key]) for t in trips) / len(trips), 2)

    arrived = max(int(s["arrived"]) for s in steps if float(s["time"]) <= DEMAND_END)
    metrics = {
        "avg_waiting_s": mean("waitingTime"),
        "avg_travel_time_s": mean("duration"),
        "avg_time_loss_s": mean("timeLoss"),
        "avg_stops": mean("waitingCount"),
        # Toplam yol / toplam süre: uzun süren yolculuklar da ağırlığınca sayılır
        "avg_speed_mps": round(sum(float(t["routeLength"]) for t in trips)
                               / sum(float(t["duration"]) for t in trips), 3),
        "throughput_veh_h": round(arrived * 3600 / DEMAND_END, 1),
    }
    series = [{"sim_time": int(float(s["time"])), "running": int(s["running"]), "halting": int(s["halting"])}
              for s in steps if float(s["time"]) % SERIES_STEP == 0]
    return metrics, series


def queue_metrics(env, run_id, names):
    """Kuyruk ve bekleme: koşu geneli (tek satır) ve kavşak bazında."""
    per_step = ("SELECT sim_time, tls_id, sum(queue) AS q, sum(waiting_time) AS w, sum(veh_count) AS n "
                "FROM traffic.raw WHERE run_id = '{}' AND sim_time <= {} GROUP BY sim_time, tls_id"
                ).format(run_id, DEMAND_END)
    junctions = query(env, f"SELECT tls_id, round(avg(q), 2) AS avg_queue, toInt32(max(q)) AS max_queue, "
                           f"round(sum(w) / greatest(sum(n), 1), 2) AS avg_wait_s "
                           f"FROM ({per_step}) GROUP BY tls_id ORDER BY tls_id")
    for j in junctions:
        j["junction"] = names.get(j["tls_id"], j["tls_id"])
        del j["tls_id"]
    total = query(env, f"SELECT round(avg(t), 2) AS avg_queue, toInt32(max(t)) AS max_queue "
                       f"FROM (SELECT sim_time, sum(q) AS t FROM ({per_step}) GROUP BY sim_time)")[0]
    return total, sorted(junctions, key=lambda j: j["junction"])


def system_metrics(env, meta):
    """Gecikme, Spark işleme hızı ve pencere bütünlüğü."""
    run_id = meta["run_id"]
    latency = query(env, f"SELECT tls_id, program_id, sim_time, round(e2e_ms, 1) AS e2e_ms, "
                         f"round(analysis_ms, 1) AS analysis_ms, round(apply_ms, 1) AS apply_ms "
                         f"FROM traffic.v_latency WHERE run_id = '{run_id}' AND status = 'applied' "
                         f"ORDER BY sim_time")
    # system.stats'taki run_id Spark açılırken sabitlenir, bu yüzden koşunun saat aralığı kullanılır
    spark = query(env, f"SELECT round(avg(processed_rows_per_second), 1) AS spark_rows_per_s, "
                       f"round(avg(batch_duration_ms), 1) AS spark_batch_ms FROM traffic.stats "
                       f"WHERE recorded_at BETWEEN {meta['started_at']} AND {meta['ended_at']} "
                       f"AND num_input_rows > 0")[0]
    windows = query(env, f"SELECT sum(got) AS got, sum(want) AS want FROM ("
                         f"SELECT uniqExact(window_end) AS got, "
                         f"(max(window_end) - min(window_end)) / {WINDOW_SLIDE} + 1 AS want "
                         f"FROM traffic.metrics WHERE run_id = '{run_id}' GROUP BY tls_id, approach_group)")[0]
    e2e = sorted(r["e2e_ms"] for r in latency)
    return latency, {
        **spark,
        "window_pct": round(100 * float(windows["got"]) / float(windows["want"]), 2),
        "e2e_mean_ms": round(sum(e2e) / len(e2e), 1) if e2e else None,
        "e2e_max_ms": e2e[-1] if e2e else None,
    }


def write_csv(name, rows):
    if not rows:
        print(f"  {name}: veri yok, yazılmadı")
        return
    with open(os.path.join(DATA, name), "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)
    print(f"  {name}: {len(rows)} satır")


def main():
    p = argparse.ArgumentParser(description="Koşu çıktılarını CSV'lere toplar")
    p.add_argument("--seeds", nargs="+", type=int, default=SEEDS)
    args = p.parse_args()
    env = load_env()
    with open(os.path.join(ROOT, "config", "control.yaml"), encoding="utf-8") as f:
        names = {str(tls): name for name, tls in yaml.safe_load(f)["intersections"].items()}

    runs, junctions, series, latency, missing = [], [], [], [], []
    for seed in args.seeds:
        for scenario in SCENARIOS:
            for mode in MODES:
                run_id = f"{scenario}_seed{seed}_{mode}"
                out_dir = os.path.join(RESULTS, run_id)
                meta_path = os.path.join(out_dir, "meta.json")
                if not os.path.exists(meta_path):
                    missing.append(run_id)
                    continue
                with open(meta_path, encoding="utf-8") as f:
                    meta = json.load(f)
                key = {"run_id": run_id, "scenario": scenario, "seed": seed, "mode": mode}
                traffic, run_series = traffic_metrics(out_dir)
                queue, run_junctions = queue_metrics(env, run_id, names)
                run_latency, system = system_metrics(env, meta)
                runs.append({**key, **traffic, **queue,
                             "halting_veh_hours": meta["halting_veh_hours"], "sim_end_s": meta["sim_end"],
                             "arrived": meta["arrived"], "unfinished": meta["unfinished"],
                             "teleports": meta["teleports"], "applied_commands": meta["applied_commands"],
                             "continuity_pct": meta["continuity_pct"], **system})
                junctions += [{**key, "junction": j.pop("junction"), **j} for j in run_junctions]
                series += [{**key, **s} for s in run_series]
                latency += [{"run_id": run_id, "junction": names.get(r.pop("tls_id")), **r} for r in run_latency]

    os.makedirs(DATA, exist_ok=True)
    print(f"{len(runs)} koşu toplandı -> experiments/data/")
    write_csv("runs.csv", runs)
    write_csv("junctions.csv", junctions)
    write_csv("timeseries.csv", series)
    write_csv("latency.csv", latency)
    if missing:
        print(f"UYARI: {len(missing)} koşu eksik: {', '.join(missing)}")


if __name__ == "__main__":
    main()