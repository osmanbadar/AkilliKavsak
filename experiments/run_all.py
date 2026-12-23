"""Deney otomasyonu: senaryo x seed x mod koşularını sırayla çalıştırır.

Her koşuda: karar servisini doğru moda alır, bridge'i çalıştırır, SUMO çıktılarını
experiments/results/<run_id>/ klasörüne yazar ve koşunun eksiksiz olduğunu denetler.
Başarılı koşu meta.json bırakır; betik yeniden başlatılırsa bu koşular atlanır.

Kullanım (proje kökünden, önce: docker compose up -d --build):
  python experiments/run_all.py                                  # 18 final koşu
  python experiments/run_all.py --seeds 99                       # pilot
  python experiments/run_all.py --scenarios surge --seeds 1 --modes fixed
  python experiments/run_all.py --dry-run                        # yalnızca listele
"""
import argparse
import json
import os
import shutil
import subprocess
import sys
import time
import urllib.request
import xml.etree.ElementTree as ET
from urllib.parse import quote

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
RESULTS = os.path.join(ROOT, "experiments", "results")
SCENARIO_DIR = os.path.join(ROOT, "sumo", "scenarios")
PLANS = os.path.join(ROOT, "sumo", "plans", "plans.add.xml")

SCENARIOS = ["normal", "surge", "lane_closure"]
SEEDS = [1, 2, 3]
MODES = ["fixed", "adaptive"]
TABLES = ["raw", "metrics", "commands", "applied"]
DRAIN_S = 20          # koşu bitince son mesajların ClickHouse'a inmesi için bekleme (sn)
MAX_SLOWDOWN = 1.10   # gerçek süre beklenenin bu katını aşarsa koşu geçersiz (Mac uyudu vb.)


def load_env():
    """.env dosyasını okur; kabukta tanımlı değişkenler önceliklidir."""
    env = {}
    with open(os.path.join(ROOT, ".env"), encoding="utf-8") as f:
        for line in f:
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                env[key.strip()] = value.strip()
    return {**env, **os.environ}


def clickhouse(env, sql):
    """ClickHouse'a HTTP ile sorgu gönderir, cevabı metin olarak döndürür."""
    url = env.get("CLICKHOUSE_URL", "http://localhost:8123") + "/?mutations_sync=1&query=" + quote(sql)
    req = urllib.request.Request(url, data=b"", headers={
        "X-ClickHouse-User": env.get("CLICKHOUSE_USER", "kavsak"),
        "X-ClickHouse-Key": env.get("CLICKHOUSE_PASSWORD", "kavsak123")})
    with urllib.request.urlopen(req, timeout=120) as r:
        return r.read().decode().strip()


def check_services(env):
    """Gerekli servisler çalışmıyorsa koşuya başlamadan durur."""
    out = subprocess.run(["docker", "compose", "ps", "--status", "running", "--services"],
                         cwd=ROOT, env=env, capture_output=True, text=True)
    missing = {"kafka", "clickhouse", "spark-streaming"} - set(out.stdout.split())
    if missing:
        sys.exit(f"Çalışmayan servisler: {', '.join(sorted(missing))}. Önce: docker compose up -d --build")

def stop_demo(env):
    """docker compose up ile açılan demo simülasyonunu durdurur; deneyin Spark yükünü değiştirmesin."""
    subprocess.run(["docker", "compose", "stop", "sumo-bridge"], cwd=ROOT, env=env,
                   check=True, capture_output=True, text=True)

def set_mode(env, mode):
    """Karar servisini verilen modla yeniden oluşturur ve dinlemeye başlamasını bekler."""
    subprocess.run(["docker", "compose", "up", "-d", "--no-deps", "--force-recreate", "decision-service"],
                   cwd=ROOT, env={**env, "CONTROL_MODE": mode}, check=True, capture_output=True, text=True)
    for _ in range(30):
        log = subprocess.run(["docker", "compose", "logs", "--no-log-prefix", "decision-service"],
                             cwd=ROOT, env=env, capture_output=True, text=True).stdout
        if "başladı" in log:
            if f"mode={mode}" not in log:
                raise RuntimeError(f"karar servisi {mode} modunda açılmadı, docker-compose.yml'deki "
                                   "CONTROL_MODE satırını kontrol et")
            time.sleep(5)
            return
        time.sleep(1)
    raise RuntimeError("karar servisi 30 sn içinde başlamadı")


def run_bridge(env, run_id, scenario, seed, mode, args, out_dir):
    """Bridge'i çalıştırır ve geçen gerçek süreyi (sn) döndürür."""
    plans = PLANS
    if scenario == "lane_closure":
        plans += "," + os.path.join(SCENARIO_DIR, "lane_closure.add.xml")
    routes = ",".join([os.path.join(SCENARIO_DIR, f"base_seed{seed}.rou.xml"),
                       os.path.join(SCENARIO_DIR, f"{scenario}.flows.xml")])
    cmd = [sys.executable, "-u", os.path.join(ROOT, "services", "sumo-bridge", "bridge.py"),
           "--routes", routes, "--plans", plans, "--run-id", run_id, "--mode", mode,
           "--seed", str(seed), "--end", str(args.end), "--step-delay", str(args.step_delay),
           "--output-dir", out_dir]
    start = time.time()
    with open(os.path.join(out_dir, "bridge.log"), "w", encoding="utf-8") as log:
        code = subprocess.run(cmd, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT).returncode
    if code != 0:
        raise RuntimeError(f"bridge hata verdi (kod {code}), bkz. {out_dir}/bridge.log")
    return time.time() - start


def check_run(env, run_id, mode, args, out_dir, elapsed):
    """Koşunun eksiksiz olduğunu denetler, meta.json'a yazılacak özeti döndürür."""
    steps = [s.attrib for s in ET.parse(os.path.join(out_dir, "summary.xml")).getroot()]
    expected = len(steps) * args.step_delay
    if elapsed > expected * MAX_SLOWDOWN + 30:
        raise RuntimeError(f"koşu {elapsed:.0f} sn sürdü, beklenen {expected:.0f} sn (bilgisayar uyumuş olabilir)")
    continuity = float(clickhouse(
        env, f"SELECT continuity_pct FROM traffic.v_continuity WHERE run_id = '{run_id}'") or 0)
    if continuity < 99:
        raise RuntimeError(f"veri sürekliliği %{continuity}, en az %99 olmalı")
    windows = int(clickhouse(env, f"SELECT count() FROM traffic.metrics WHERE run_id = '{run_id}'"))
    if windows == 0:
        raise RuntimeError("Spark bu koşu için hiç metrik üretmedi")
    applied = int(clickhouse(
        env, f"SELECT count() FROM traffic.applied WHERE run_id = '{run_id}' AND status = 'applied'"))
    if mode == "fixed" and applied:
        raise RuntimeError(f"sabit modda {applied} komut uygulanmış")
    teleports = ET.parse(os.path.join(out_dir, "statistics.xml")).getroot().find("teleports").get("total")
    return {"sim_end": float(steps[-1]["time"]), "arrived": int(steps[-1]["arrived"]),
            "unfinished": int(steps[-1]["running"]) + int(steps[-1]["waiting"]),
            "teleports": int(teleports),
            "halting_veh_hours": round(sum(int(s["halting"]) for s in steps) / 3600, 2),
            "continuity_pct": continuity, "metric_windows": windows, "applied_commands": applied}


def is_done(job, args):
    """Koşu aynı süre ve hız ayarıyla daha önce başarıyla bittiyse True döndürür."""
    path = os.path.join(RESULTS, "{}_seed{}_{}".format(*job), "meta.json")
    if not os.path.exists(path):
        return False
    with open(path, encoding="utf-8") as f:
        meta = json.load(f)
    return meta["end"] == args.end and meta["step_delay"] == args.step_delay


def run_one(env, scenario, seed, mode, args):
    run_id = f"{scenario}_seed{seed}_{mode}"
    out_dir = os.path.join(RESULTS, run_id)
    set_mode(env, mode)     # silmeden önce: yarım koşunun yoldaki son mesajları da inmiş olur
    shutil.rmtree(out_dir, ignore_errors=True)      # yarım kalmış koşunun dosyaları
    os.makedirs(out_dir)
    for table in TABLES:                            # yarım kalmış koşunun satırları
        clickhouse(env, f"ALTER TABLE traffic.{table} DELETE WHERE run_id = '{run_id}'")
    started_at = time.time()
    elapsed = run_bridge(env, run_id, scenario, seed, mode, args, out_dir)
    ended_at = time.time()
    time.sleep(DRAIN_S)
    meta = {"run_id": run_id, "scenario": scenario, "seed": seed, "mode": mode,
            "end": args.end, "step_delay": args.step_delay,
            "started_at": started_at, "ended_at": ended_at,
            **check_run(env, run_id, mode, args, out_dir, elapsed)}
    with open(os.path.join(out_dir, "meta.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=2, ensure_ascii=False)
    return meta


def parse_args(env):
    p = argparse.ArgumentParser(description="Deney koşularını sırayla çalıştırır")
    p.add_argument("--scenarios", nargs="+", default=SCENARIOS, choices=SCENARIOS)
    p.add_argument("--seeds", nargs="+", type=int, default=SEEDS)
    p.add_argument("--modes", nargs="+", default=MODES, choices=MODES)
    p.add_argument("--end", type=float, default=3000, help="en uzun simülasyon süresi; ağ boşalınca erken biter")
    p.add_argument("--step-delay", type=float, default=float(env.get("STEP_DELAY", "0.5")))
    p.add_argument("--force", action="store_true", help="bitmiş koşuları da yeniden çalıştır")
    p.add_argument("--dry-run", action="store_true", help="yalnızca yapılacak koşuları listele")
    return p.parse_args()


def main():
    env = load_env()
    args = parse_args(env)
    if "SUMO_HOME" not in env:
        import sumo
        env["SUMO_HOME"] = sumo.SUMO_HOME
    env["PATH"] = os.path.join(env["SUMO_HOME"], "bin") + os.pathsep + env["PATH"]

    # Sabit ve adaptif koşu art arda yapılır: bilgisayarın durumu ikisi için de benzer olur
    jobs = [(sc, seed, mode) for seed in args.seeds for sc in args.scenarios for mode in args.modes]
    todo = [j for j in jobs if args.force or not is_done(j, args)]
    print(f"Toplam {len(jobs)} koşu, {len(jobs) - len(todo)} tanesi bitmiş, {len(todo)} tanesi yapılacak "
          f"(step_delay={args.step_delay}, end={args.end:.0f})", flush=True)
    if args.dry_run:
        for j in todo:
            print("  {}_seed{}_{}".format(*j))
        return
    if not todo:
        return

    check_services(env)
    stop_demo(env)
    if sys.platform == "darwin":       # betik çalıştığı sürece Mac'in boşta uyumasını engeller
        subprocess.Popen(["caffeinate", "-i", "-w", str(os.getpid())])

    failed = []
    for i, (scenario, seed, mode) in enumerate(todo, 1):
        run_id = f"{scenario}_seed{seed}_{mode}"
        print(f"[{i}/{len(todo)}] {time.strftime('%H:%M')} {run_id} başladı", flush=True)
        try:
            m = run_one(env, scenario, seed, mode, args)
            print(f"        tamam: durma {m['halting_veh_hours']} araç·saat, biten {m['arrived']}, "
                  f"bitmeyen {m['unfinished']}, ışınlanma {m['teleports']}, komut {m['applied_commands']}, "
                  f"süreklilik %{m['continuity_pct']}", flush=True)
        except (RuntimeError, OSError, ET.ParseError, subprocess.CalledProcessError) as e:
            failed.append(run_id)
            print(f"        HATA: {e}", flush=True)
            if isinstance(e, subprocess.CalledProcessError):
                print(e.stderr, flush=True)

    print(f"Bitti: {len(todo) - len(failed)} başarılı, {len(failed)} hatalı")
    if failed:
        sys.exit("Hatalı koşular: " + ", ".join(failed) + "\nAynı komutu tekrar çalıştır, yalnızca bunlar koşulur.")


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        sys.exit("\nDurduruldu. Aynı komut kaldığı yerden devam eder, yarım kalan koşu baştan yapılır.")