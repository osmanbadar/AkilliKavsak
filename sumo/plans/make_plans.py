"""Her trafik ışığı için yön gruplarını (NS/EW) bulur ve 3 sinyal planı üretir.

Çıktılar (sumo/plans/):
  approaches.json : tls_id -> şerit -> {approach, group, edge, street}
  plans.add.xml   : her kavşak için fixed / ns_priority / ew_priority programları

Kullanım: python sumo/plans/make_plans.py
"""
import json
import math
import os
import sys
from xml.sax.saxutils import quoteattr

sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import sumolib  # noqa: E402

HERE = os.path.dirname(os.path.abspath(__file__))
NET = os.path.join(HERE, "..", "network", "net.net.xml")

PRIORITY_FACTOR = 1.5   # öncelikli yönün yeşil fazları bu oranda uzar
OTHER_FACTOR = 0.67     # diğer yönün yeşil fazları bu oranda kısalır
MIN_GREEN = 5           # hiçbir yeşil faz bundan kısa olamaz (sn)
def approach_of(lane):
    """Şeridin kavşağa giriş yönünü bulur. Araç kuzeye gidiyorsa güneyden geliyordur."""
    (x1, y1), (x2, y2) = lane.getShape()[-2], lane.getShape()[-1]
    heading = math.degrees(math.atan2(x2 - x1, y2 - y1)) % 360   # 0 = kuzey, 90 = doğu
    side = ["S", "W", "N", "E"][int(((heading + 45) % 360) // 90)]
    return side, ("NS" if side in ("N", "S") else "EW")


def phase_groups(phases, link_group):
    """Her yeşil fazın hangi yön grubuna hizmet ettiğini bulur (sarı fazlar None)."""
    greens = [i for i, p in enumerate(phases) if "y" not in p.state and any(c in "Gg" for c in p.state)]
    # Her yeşil fazda yanan bağlantılar ayırt edici değildir, sayılmaz
    always = {k for k in range(len(phases[0].state)) if all(phases[i].state[k] in "Gg" for i in greens)}
    result = [None] * len(phases)
    for i in greens:
        count = {"NS": 0, "EW": 0}
        for k, c in enumerate(phases[i].state):
            if c in "Gg" and k not in always and k in link_group:
                count[link_group[k]] += 1
        if count["NS"] != count["EW"]:
            result[i] = max(count, key=count.get)
    return result


def priority_durations(phases, groups, prio):
    """Öncelikli grubun yeşillerini uzatır, diğerini kısaltır; toplam yeşil süre (döngü) korunur."""
    if not any(groups):          # yön ayrımı yoksa (ör. tek yaklaşımlı kavşak) plan değişmez
        return [p.duration for p in phases]
    total = sum(p.duration for p, g in zip(phases, groups) if g)
    raw = [p.duration * (PRIORITY_FACTOR if g == prio else OTHER_FACTOR) if g else None
           for p, g in zip(phases, groups)]
    scale = total / sum(r for r in raw if r is not None)
    return [max(MIN_GREEN, round(r * scale)) if r is not None else p.duration
            for p, r in zip(phases, raw)]


def tl_xml(tls_id, program_id, phases, durations):
    lines = [f'    <tlLogic id={quoteattr(tls_id)} type="static" programID="{program_id}" offset="0">']
    lines += [f'        <phase duration="{d}" state="{p.state}"/>' for p, d in zip(phases, durations)]
    return lines + ["    </tlLogic>"]


def main():
    net = sumolib.net.readNet(NET, withPrograms=True)
    approaches, xml = {}, ["<additional>"]
    for tls in sorted(net.getTrafficLights(), key=lambda t: t.getID()):
        tid = tls.getID()
        link_group, lanes = {}, {}
        for in_lane, _, idx in tls.getConnections():
            side, group = approach_of(in_lane)
            link_group[idx] = group
            lanes[in_lane.getID()] = {"approach": side, "group": group,
                                      "edge": in_lane.getEdge().getID(),
                                      "street": in_lane.getEdge().getName()}
        approaches[tid] = dict(sorted(lanes.items()))

        phases = list(tls.getPrograms().values())[0].getPhases()
        groups = phase_groups(phases, link_group)
        fixed = [p.duration for p in phases]
        # fixed EN SON yazılır: SUMO son yüklenen programı aktif yapar
        xml += tl_xml(tid, "ns_priority", phases, priority_durations(phases, groups, "NS"))
        xml += tl_xml(tid, "ew_priority", phases, priority_durations(phases, groups, "EW"))
        xml += tl_xml(tid, "fixed", phases, fixed)

        print(f"{tid[:40]:40s} faz grupları={[g or '-' for g in groups]}")
        print(f"{'':40s} fixed={fixed}")
        print(f"{'':40s} ns   ={priority_durations(phases, groups, 'NS')}")
        print(f"{'':40s} ew   ={priority_durations(phases, groups, 'EW')}")

    xml.append("</additional>")
    with open(os.path.join(HERE, "plans.add.xml"), "w", encoding="utf-8") as f:
        f.write("\n".join(xml) + "\n")
    with open(os.path.join(HERE, "approaches.json"), "w", encoding="utf-8") as f:
        json.dump(approaches, f, ensure_ascii=False, indent=2)

if __name__ == "__main__":
    main()