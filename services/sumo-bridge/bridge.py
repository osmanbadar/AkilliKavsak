"""sumo-bridge: SUMO <-> Kafka köprüsü.

Her simülasyon adımında (1 sn) kontrol edilen kavşakların giriş şeritlerini okur
ve traffic.raw'a yazar. signal.commands'ı dinler, gelen planı TraCI setProgram ile
uygular ve sonucu signal.applied'a yazar.

Kullanım (proje kökünden):
  python services/sumo-bridge/bridge.py --routes <rou.xml> --run-id normal_seed1_fixed
"""
import argparse
import json
import os
import sys
import time

import yaml
from confluent_kafka import Consumer, Producer
sys.path.append(os.path.join(os.environ["SUMO_HOME"], "tools"))
import traci  # noqa: E402

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))

def parse_args():
    env = os.environ.get
    p = argparse.ArgumentParser(description="SUMO <-> Kafka köprüsü")
    p.add_argument("--net", default=env("SUMO_NET", f"{ROOT}/sumo/network/net.net.xml"))
    p.add_argument("--routes", default=env("SUMO_ROUTES"), required=env("SUMO_ROUTES") is None)
    p.add_argument("--plans", default=env("SUMO_PLANS", f"{ROOT}/sumo/plans/plans.add.xml"))
    p.add_argument("--approaches", default=f"{ROOT}/sumo/plans/approaches.json")
    p.add_argument("--control", default=f"{ROOT}/config/control.yaml")
    p.add_argument("--run-id", default=env("RUN_ID", "test_seed1_fixed"))
    p.add_argument("--mode", default=env("CONTROL_MODE", "fixed"), choices=["fixed", "adaptive"])
    p.add_argument("--seed", type=int, default=int(env("SUMO_SEED", "1")))
    p.add_argument("--end", type=float, default=float(env("SUMO_END", "3600")))
    p.add_argument("--step-delay", type=float, default=float(env("STEP_DELAY", "1.0")),
                   help="1 simülasyon saniyesinin gerçek süresi (sn). 1.0 = gerçek zaman")
    p.add_argument("--bootstrap", default=env("BRIDGE_BOOTSTRAP", "localhost:9092"))
    p.add_argument("--output-dir", default=None, help="SUMO tripinfo/summary çıktı klasörü")
    p.add_argument("--gui", action="store_true", help="sumo-gui ile çalıştır")
    return p.parse_args()


def load_lanes(args):
    """Kontrol edilen kavşakların şeritlerini approaches.json'dan yükler."""
    with open(args.control, encoding="utf-8") as f:
        controlled = set(str(v) for v in yaml.safe_load(f)["intersections"].values())
    with open(args.approaches, encoding="utf-8") as f:
        approaches = json.load(f)
    return {tls: lanes for tls, lanes in approaches.items() if tls in controlled}


def start_sumo(args):
    cmd = ["sumo-gui" if args.gui else "sumo",
           "-n", args.net, "-r", args.routes, "-a", args.plans,
           "--seed", str(args.seed), "--end", str(args.end),
           "--step-length", "1", "--time-to-teleport", "300",
           "--no-step-log", "--no-warnings"]
    if args.output_dir:
        os.makedirs(args.output_dir, exist_ok=True)
        cmd += ["--tripinfo-output", os.path.join(args.output_dir, "tripinfo.xml"),
                "--summary-output", os.path.join(args.output_dir, "summary.xml"),
                "--statistic-output", os.path.join(args.output_dir, "statistics.xml")]
    traci.start(cmd)


def read_lane(lane_id):
    veh = traci.lane.getLastStepVehicleNumber(lane_id)
    return {
        "queue": traci.lane.getLastStepHaltingNumber(lane_id),
        "waiting_time": round(traci.lane.getWaitingTime(lane_id), 2),
        # Boş şeritte SUMO hız sınırını döndürür, bu yüzden null gönderilir
        "mean_speed": round(traci.lane.getLastStepMeanSpeed(lane_id), 2) if veh > 0 else None,
        "occupancy": round(traci.lane.getLastStepOccupancy(lane_id) / 100.0, 4),  # % -> 0-1
        "veh_count": veh,
    }


def handle_command(cmd, args, producer, topic_applied):
    """signal.commands mesajını uygular ve signal.applied'a sonucu yazar."""
    tls = cmd.get("tls_id")
    program = cmd.get("program_id")
    previous = traci.trafficlight.getProgram(tls)
    valid = {lg.programID for lg in traci.trafficlight.getAllProgramLogics(tls)}
    if args.mode != "adaptive" or program not in valid or program == previous:
        status = "skipped"
    else:
        traci.trafficlight.setProgram(tls, program)
        status = "applied"
    applied = {
        "command_id": cmd.get("command_id"), "run_id": args.run_id, "tls_id": tls,
        "program_id": program, "previous_program": previous, "status": status,
        "max_produced_at": cmd.get("max_produced_at"), "decided_at": cmd.get("decided_at"),
        "applied_at": time.time(), "sim_time": traci.simulation.getTime(),
    }
    producer.produce(topic_applied, key=tls, value=json.dumps(applied))
    print(f"[komut] t={applied['sim_time']:.0f} {tls[:20]} {previous} -> {program}: {status}", flush=True)


def main():
    args = parse_args()
    env = os.environ.get
    topic_raw = env("TOPIC_TRAFFIC_RAW", "traffic.raw")
    topic_cmd = env("TOPIC_SIGNAL_COMMANDS", "signal.commands")
    topic_applied = env("TOPIC_SIGNAL_APPLIED", "signal.applied")

    lanes = load_lanes(args)
    producer = Producer({"bootstrap.servers": args.bootstrap, "linger.ms": 20})
    consumer = Consumer({"bootstrap.servers": args.bootstrap,
                         "group.id": f"sumo-bridge-{args.run_id}",
                         "auto.offset.reset": "latest"})
    consumer.subscribe([topic_cmd])

    start_sumo(args)
    print(f"[bridge] run_id={args.run_id} mode={args.mode} kavşak={len(lanes)} "
          f"şerit={sum(len(v) for v in lanes.values())}", flush=True)

    seq = 0
    try:
        while traci.simulation.getMinExpectedNumber() > 0 and traci.simulation.getTime() < args.end:
            step_start = time.time()
            traci.simulationStep()
            sim_time = traci.simulation.getTime()

            # 1) Şerit verilerini traffic.raw'a yaz
            for tls, tls_lanes in lanes.items():
                program = traci.trafficlight.getProgram(tls)
                for lane_id, info in tls_lanes.items():
                    msg = {"run_id": args.run_id, "seq": seq, "sim_time": sim_time,
                           "produced_at": time.time(), "tls_id": tls,
                           "approach": info["approach"], "approach_group": info["group"],
                           "lane_id": lane_id, **read_lane(lane_id), "current_program": program}
                    producer.produce(topic_raw, key=tls, value=json.dumps(msg))
                    seq += 1
            producer.poll(0)

            if int(sim_time) % 60 == 0:
                print(f"[bridge] t={sim_time:.0f} araç={traci.vehicle.getIDCount()} mesaj={seq}", flush=True)

            # 2) Adımın kalan süresinde komut dinle: komut gelir gelmez uygulanır.
            #    Böylece adım toplam step_delay sürer (gerçek zamana göre ilerler).
            deadline = step_start + args.step_delay
            while True:
                m = consumer.poll(max(0.0, deadline - time.time()))
                if m is not None and not m.error():
                    cmd = json.loads(m.value())
                    if cmd.get("run_id") == args.run_id and cmd.get("tls_id") in lanes:
                        handle_command(cmd, args, producer, topic_applied)
                        producer.poll(0)
                if time.time() >= deadline:
                    break
    finally:
        traci.close()
        producer.flush(10)
        consumer.close()
        print(f"[bridge] bitti, toplam mesaj={seq}", flush=True)


if __name__ == "__main__":
    main()