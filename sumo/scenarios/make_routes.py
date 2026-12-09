"""3 senaryo × seed için SUMO trafik dosyalarını üretir.

Her seed için:
  base_seed<n>.rou.xml   : ağın bütün girişlerinden rastgele taban trafik (randomTrips, seed'e bağlı)
Her senaryo için:
  <senaryo>.flows.xml    : ana akslardaki yönlü akımlar (probability → SUMO --seed'e göre değişir)
  lane_closure.add.xml   : şerit kapatma (sadece lane_closure senaryosunda)

Bir koşu = base_seed<n>.rou.xml + <senaryo>.flows.xml, SUMO --seed <n>.
fixed ve adaptive koşuları AYNI dosyaları ve AYNI seed'i kullanır.

Kullanım: python sumo/scenarios/make_routes.py
"""
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
NET = os.path.join(HERE, "..", "network", "net.net.xml")
SEEDS = [1, 2, 3, 99]          # 99 = pilot (eşik kalibrasyonu), sonuçlara katılmaz
END = 1800                     # senaryo süresi (sn); ilk 300 sn ısınma
BASE_PERIOD = 1.5              # taban trafik: her 1,5 sn'de bir araç (≈2400 araç/saat)
EVENT_BEGIN, EVENT_END = 600, 1500   # surge ve şerit kapatma zaman aralığı

# Ana akslar (giriş kenarı -> çıkış kenarı)
NS_NORTHBOUND = ("83239151#0", "122585649#2")    # Gazanfer Bilge Blv, güneyden kuzeye (J2 -> J1)
NS_SOUTHBOUND = ("875606265#0", "83239173#2")    # Gazanfer Bilge Blv, kuzeyden güneye (J1 -> J2)
EW_EASTBOUND = ("200976551#0", "694477600#3")    # Cumhuriyet -> Atatürk Blv, batıdan doğuya (J3 -> J2)
EW_WESTBOUND = ("200976644#0", "227465514#6")    # Atatürk -> Cumhuriyet Blv, doğudan batıya (J2 -> J3)
CLOSED_LANE = "200976551#12_1"                   # Cumhuriyet Blv, J2 batı girişinin sol şeridi

# Saatlik araç sayısı (veh/h); probability = veh/h / 3600
NORMAL = {NS_NORTHBOUND: 300, NS_SOUTHBOUND: 300, EW_EASTBOUND: 250, EW_WESTBOUND: 250}
SURGE_EXTRA = {NS_NORTHBOUND: 900}               # surge: kuzeye ek yoğunluk


def flow(fid, od, vph, begin=0, end=END):
    return (f'    <flow id="{fid}" from="{od[0]}" to="{od[1]}" begin="{begin}" end="{end}" '
            f'probability="{vph / 3600:.4f}" departLane="best" departSpeed="max"/>')


def write_flows(name, extra_lines=()):
    lines = ['<routes>']
    for i, (od, vph) in enumerate(NORMAL.items()):
        lines.append(flow(f"{name}_main{i}", od, vph))
    lines += list(extra_lines)
    lines.append('</routes>')
    with open(os.path.join(HERE, f"{name}.flows.xml"), "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")


def main():
    # 1) Taban trafik, her seed için
    tools = os.path.join(os.environ["SUMO_HOME"], "tools")
    for seed in SEEDS:
        out = os.path.join(HERE, f"base_seed{seed}.rou.xml")
        subprocess.run([sys.executable, os.path.join(tools, "randomTrips.py"), "-n", NET,
                        "-e", str(END), "-p", str(BASE_PERIOD), "--seed", str(seed),
                        "--fringe-factor", "100", "--validate", "--prefix", "b",
                        "-o", os.path.join(HERE, f"base_seed{seed}.trips.xml"), "-r", out],
                       check=True, capture_output=True)
        os.remove(os.path.join(HERE, f"base_seed{seed}.trips.xml"))
        print("Yazıldı:", os.path.basename(out))

    # 2) Senaryo akımları
    write_flows("normal")
    write_flows("surge", [flow(f"surge_extra{i}", od, vph, EVENT_BEGIN, EVENT_END)
                          for i, (od, vph) in enumerate(SURGE_EXTRA.items())])
    write_flows("lane_closure")
    with open(os.path.join(HERE, "lane_closure.add.xml"), "w", encoding="utf-8") as f:
        f.write(f'''<additional>
    <rerouter id="lane_closure" edges="{CLOSED_LANE.rsplit("_", 1)[0]}">
        <interval begin="{EVENT_BEGIN}" end="{EVENT_END}">
            <closingLaneReroute id="{CLOSED_LANE}" disallow="passenger"/>
        </interval>
    </rerouter>
</additional>
''')
    print("Yazıldı: normal/surge/lane_closure.flows.xml, lane_closure.add.xml")


if __name__ == "__main__":
    main()