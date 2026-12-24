"""18 final koşunun sonuçlarından tablo ve grafik üretir.

Girdi : experiments/data/*.csv (collect.py çıktısı)
Çıktı : experiments/analysis/ altında tablolar (.csv, .md) ve grafikler (.png)
Çalıştırma: python experiments/analyze.py
"""
from pathlib import Path

import matplotlib
matplotlib.use("Agg")                      # ekran olmadan PNG üret
import matplotlib.pyplot as plt
import pandas as pd

DATA = Path(__file__).parent / "data"
OUT = Path(__file__).parent / "analysis"
SCENARIOS = ["normal", "surge", "lane_closure"]
MODES = ["fixed", "adaptive"]
COLORS = {"fixed": "#7f7f7f", "adaptive": "#1f77b4"}
LABELS = {"fixed": "Sabit", "adaptive": "Adaptif"}

# metrik sütunu -> (rapordaki ad, küçük olan iyi mi?)
METRICS = {
    "halting_veh_hours": ("Toplam durma (araç·saat)", True),
    "avg_waiting_s": ("Ortalama bekleme (sn)", True),
    "avg_travel_time_s": ("Ortalama seyahat süresi (sn)", True),
    "avg_stops": ("Ortalama duruş sayısı", True),
    "avg_queue": ("Ortalama kuyruk (araç)", True),
    "max_queue": ("En yüksek kuyruk (araç)", True),
    "avg_speed_mps": ("Ortalama hız (m/sn)", False),
    "throughput_veh_h": ("Throughput (araç/saat)", False),
}


def summary_table(runs):
    """Her senaryo ve mod için seed ortalaması ± std, yüzde iyileşme."""
    rows = []
    for col, (name, lower_better) in METRICS.items():
        for sc in SCENARIOS:
            g = runs[runs.scenario == sc].groupby("mode")[col]
            mean, std = g.mean(), g.std()
            f, a = mean["fixed"], mean["adaptive"]
            change = (f - a) / f * 100 if lower_better else (a - f) / f * 100
            rows.append({
                "metrik": name, "senaryo": sc,
                "sabit": f"{f:.2f} ± {std['fixed']:.2f}",
                "adaptif": f"{a:.2f} ± {std['adaptive']:.2f}",
                "iyilesme_pct": round(change, 1),
            })
    return pd.DataFrame(rows)


def seed_table(runs):
    """Toplam durmada seed bazında yüzde iyileşme."""
    p = runs.pivot_table(index=["scenario", "seed"], columns="mode",
                         values="halting_veh_hours")
    p = p[["fixed", "adaptive"]]
    p["iyilesme_pct"] = ((p.fixed - p.adaptive) / p.fixed * 100).round(1)
    return p.reset_index()


def system_table(runs, lat):
    ad = runs[runs["mode"] == "adaptive"]
    return pd.DataFrame([
        ("Uygulanan komut sayısı", len(lat)),
        ("Uçtan uca gecikme ort. (sn)", round(lat.e2e_ms.mean() / 1000, 2)),
        ("Uçtan uca gecikme ortanca (sn)", round(lat.e2e_ms.median() / 1000, 2)),
        ("Uçtan uca gecikme p95 (sn)", round(lat.e2e_ms.quantile(.95) / 1000, 2)),
        ("Uçtan uca gecikme en yüksek (sn)", round(lat.e2e_ms.max() / 1000, 2)),
        ("Komut uygulama ort. (ms)", round(lat.apply_ms.mean(), 2)),
        ("Spark kayıt/sn (en düşük–en yüksek)",
         f"{runs.spark_rows_per_s.min():.0f}–{runs.spark_rows_per_s.max():.0f}"),
        ("Veri sürekliliği en düşük (%)", runs.continuity_pct.min()),
        ("Pencere bütünlüğü en düşük (%)", runs.window_pct.min()),
        ("Adaptif koşu başına komut (ort.)", round(ad.applied_commands.mean(), 1)),
    ], columns=["metrik", "deger"])


def bar_chart(runs, col, ylabel, fname):
    fig, ax = plt.subplots(figsize=(7, 4))
    w = 0.38
    for i, mode in enumerate(MODES):
        g = runs[runs["mode"] == mode].groupby("scenario")[col]
        m, s = g.mean().reindex(SCENARIOS), g.std().reindex(SCENARIOS)
        x = [j + (i - 0.5) * w for j in range(len(SCENARIOS))]
        ax.bar(x, m, w, yerr=s, capsize=4, color=COLORS[mode], label=LABELS[mode])
    ax.set_xticks(range(len(SCENARIOS)), SCENARIOS)
    ax.set_ylabel(ylabel)
    ax.legend()
    ax.grid(axis="y", alpha=.3)
    fig.tight_layout()
    fig.savefig(OUT / fname, dpi=150)
    plt.close(fig)


def timeseries_chart(ts):
    fig, axes = plt.subplots(1, 3, figsize=(13, 3.8), sharey=True)
    for ax, sc in zip(axes, SCENARIOS):
        for mode in MODES:
            d = ts[(ts.scenario == sc) & (ts["mode"] == mode)]
            m = d.groupby("sim_time").halting.mean()
            ax.plot(m.index, m.values, color=COLORS[mode], label=LABELS[mode])
        if sc != "normal":
            ax.axvspan(600, 1500, color="orange", alpha=.12, label="olay (600–1500 sn)")
        ax.set_title(sc)
        ax.set_xlabel("Simülasyon zamanı (sn)")
        ax.grid(alpha=.3)
    axes[0].set_ylabel("Duran araç sayısı (3 seed ort.)")
    axes[1].legend()
    fig.tight_layout()
    fig.savefig(OUT / "zaman_serisi_durma.png", dpi=150)
    plt.close(fig)


def latency_chart(lat):
    fig, ax = plt.subplots(figsize=(7, 4))
    ax.hist(lat.e2e_ms / 1000, bins=15, color=COLORS["adaptive"], edgecolor="white")
    ax.axvline(lat.e2e_ms.mean() / 1000, color="black", ls="--",
               label=f"ortalama {lat.e2e_ms.mean() / 1000:.1f} sn")
    ax.set_xlabel("Uçtan uca gecikme (sn)")
    ax.set_ylabel("Komut sayısı")
    ax.legend()
    ax.grid(axis="y", alpha=.3)
    fig.tight_layout()
    fig.savefig(OUT / "gecikme_dagilimi.png", dpi=150)
    plt.close(fig)


def junction_chart(jn):
    d = jn[jn.scenario == "surge"].groupby(["junction", "mode"]).avg_queue.mean().unstack()
    fig, ax = plt.subplots(figsize=(6, 3.8))
    w = 0.38
    for i, mode in enumerate(MODES):
        ax.bar([j + (i - 0.5) * w for j in range(len(d))], d[mode], w,
               color=COLORS[mode], label=LABELS[mode])
    ax.set_xticks(range(len(d)), d.index)
    ax.set_ylabel("Ortalama kuyruk (araç)")
    ax.set_title("surge senaryosu, kavşak bazında")
    ax.legend()
    ax.grid(axis="y", alpha=.3)
    fig.tight_layout()
    fig.savefig(OUT / "kavsak_kuyruk_surge.png", dpi=150)
    plt.close(fig)


def save(df, name):
    df.to_csv(OUT / f"{name}.csv", index=False)
    (OUT / f"{name}.md").write_text(df.to_markdown(index=False), encoding="utf-8")


def main():
    OUT.mkdir(exist_ok=True)
    runs = pd.read_csv(DATA / "runs.csv")
    ts = pd.read_csv(DATA / "timeseries.csv")
    lat = pd.read_csv(DATA / "latency.csv")
    jn = pd.read_csv(DATA / "junctions.csv")
    assert len(runs) == 18, f"18 koşu bekleniyordu, {len(runs)} bulundu"

    summary = summary_table(runs)
    save(summary, "ozet_tablo")
    save(seed_table(runs), "seed_bazinda_durma")
    save(system_table(runs, lat), "sistem_metrikleri")

    bar_chart(runs, "halting_veh_hours", "Toplam durma (araç·saat)", "durma_bar.png")
    bar_chart(runs, "avg_waiting_s", "Ortalama bekleme (sn)", "bekleme_bar.png")
    timeseries_chart(ts)
    latency_chart(lat)
    junction_chart(jn)

    print(summary[summary.metrik.str.startswith("Toplam")].to_string(index=False))
    print(f"\nÇıktılar: {OUT}")


if __name__ == "__main__":
    main()
