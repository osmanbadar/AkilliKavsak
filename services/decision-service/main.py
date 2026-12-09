import json
import os
import signal
import yaml
from confluent_kafka import Consumer, Producer

from logic import DecisionEngine


RUNNING = True


def _handle_sig(signum, frame):
    global RUNNING
    RUNNING = False


def main():
    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    config_path = os.environ.get("CONTROL_CONFIG_PATH", "/app/config/control.yaml")
    with open(config_path, "r", encoding="utf-8") as f:
        cfg = yaml.safe_load(f)

    control_mode = os.environ.get("CONTROL_MODE", "adaptive").strip().lower()
    bootstrap = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    topic_in = os.environ.get("TOPIC_TRAFFIC_METRICS", "traffic.metrics")
    topic_out = os.environ.get("TOPIC_SIGNAL_COMMANDS", "signal.commands")

    engine = DecisionEngine(cfg)

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": "decision-service",
            "auto.offset.reset": "latest",
        }
    )
    consumer.subscribe([topic_in])

    producer = Producer({"bootstrap.servers": bootstrap})

    print(
        f"[decision-service] başladı | mode={control_mode} | in={topic_in} -> out={topic_out}",
        flush=True,
    )

    try:
        while RUNNING:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                print(f"[decision-service] consumer hatası: {msg.error()}", flush=True)
                continue

            payload = json.loads(msg.value().decode("utf-8"))
            cmd = engine.on_metrics(payload)
            if cmd is not None:
                print(f"[decision-service] karar: {json.dumps(cmd)}", flush=True)
                if control_mode == "adaptive":
                    producer.produce(
                        topic_out,
                        key=str(cmd["tls_id"]).encode("utf-8"),
                        value=json.dumps(cmd).encode("utf-8"),
                    )
                    producer.flush()
                else:
                    print(
                        f"[decision-service] CONTROL_MODE={control_mode} olduğu için komut gönderilmedi",
                        flush=True,
                    )
    finally:
        producer.flush(5)
        consumer.close()
        print("[decision-service] kapatıldı", flush=True)


if __name__ == "__main__":
    main()