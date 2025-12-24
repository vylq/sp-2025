import argparse
import json
import random
import time
from datetime import datetime

from dotenv import load_dotenv
from kafka import KafkaProducer

from config import Settings
from models import SensorEvent
from sensor_profiles import LOCATIONS, SENSOR_PROFILES


def parse_args():
    parser = argparse.ArgumentParser(description="Producer")
    parser.add_argument("--sensors", type=int, default=20)
    parser.add_argument("--interval", type=float, default=0.5)
    parser.add_argument("--anomaly-rate", type=float, default=0.02)
    parser.add_argument("--duration", type=float, default=None)
    parser.add_argument("--topic", type=str, default=None)
    parser.add_argument("--seed", type=int, default=None)
    return parser.parse_args()


def build_producer(bootstrap_servers: str):
    return KafkaProducer(
        bootstrap_servers=bootstrap_servers,
        value_serializer=lambda value: json.dumps(value, ensure_ascii=False).encode("utf-8"),
        linger_ms=50,
        retries=5,
        acks="all",
    )


def make_sensors(count, rng):
    sensors: list[dict[str, str]] = []
    sensor_types = list(SENSOR_PROFILES.keys())
    for idx in range(count):
        sensors.append(
            {
                "sensor_id": f"S{idx:04d}",
                "sensor_type": rng.choice(sensor_types),
                "location": rng.choice(LOCATIONS),
            }
        )
    return sensors


def sample_value(sensor_type, rng, anomaly_rate):
    profile = SENSOR_PROFILES[sensor_type]
    if rng.random() < anomaly_rate:
        return rng.uniform(profile["anomaly_min"], profile["anomaly_max"])
    value = rng.gauss(profile["mean"], profile["std"])
    return float(max(profile["min"], min(profile["max"], value)))


def main():
    load_dotenv(override=False)
    args = parse_args()
    settings = Settings()

    topic = args.topic or settings.kafka_topic
    rng = random.Random(args.seed)
    sensors = make_sensors(args.sensors, rng)
    producer = build_producer(settings.kafka_bootstrap_servers)

    start = time.time()
    sent = 0

    print(f"Producing to {settings.kafka_bootstrap_servers} topic={topic}")
    print(f"Sensors={len(sensors)} interval={args.interval}s anomaly_rate={args.anomaly_rate}")

    try:
        while True:
            ts = datetime.now()
            for sensor in sensors:
                profile = SENSOR_PROFILES[sensor["sensor_type"]]
                event = SensorEvent(
                    ts=ts,
                    sensor_id=sensor["sensor_id"],
                    sensor_type=sensor["sensor_type"],
                    value=sample_value(sensor["sensor_type"], rng, args.anomaly_rate),
                    unit=profile["unit"],
                    location=sensor["location"],
                )
                producer.send(topic, value=event.model_dump(mode="json"))
                sent += 1

            producer.flush(timeout=5)

            if args.duration is not None and (time.time() - start) >= args.duration:
                break

            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    finally:
        producer.flush(timeout=5)
        producer.close()

    elapsed = max(time.time() - start, 1e-6)
    print(f"Отправлено {sent} событий за {elapsed:.1f}s (~{sent/elapsed:.1f} evt/s)")


if __name__ == "__main__":
    main()
