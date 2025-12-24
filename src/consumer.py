import argparse
import json
import sys
import time
from datetime import datetime

import clickhouse_connect
from dotenv import load_dotenv
from kafka import KafkaConsumer

from config import Settings
from models import SensorEvent
from sensor_profiles import SENSOR_PROFILES


def parse_args():
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch-size", type=int, default=200)
    parser.add_argument("--flush-interval", type=float, default=2.0)
    parser.add_argument("--poll-timeout", type=float, default=1.0)
    parser.add_argument("--auto-offset-reset", choices=["earliest", "latest"], default="latest")
    parser.add_argument("--group-id", type=str, default="iot-consumer")
    parser.add_argument("--topic", type=str, default=None)
    return parser.parse_args()


def decode_event(raw: bytes):
    try:
        payload = json.loads(raw.decode("utf-8"))
        return SensorEvent.model_validate(payload)
    except Exception as exc:
        print(f"[consumer] skip invalid message: {exc}", file=sys.stderr)
        return None


def is_anomaly(event: SensorEvent):
    profile = SENSOR_PROFILES[event.sensor_type]
    return float(event.value) < profile["min"] or float(event.value) > profile["max"]


class ClickHouseWriter:
    def __init__(self, settings: Settings):
        self._client = clickhouse_connect.get_client(
            host=settings.clickhouse_host,
            port=settings.clickhouse_port,
            username=settings.clickhouse_user,
            password=settings.clickhouse_password,
            database=settings.clickhouse_database,
        )

    def insert_batch(self, events, anomalies):
        ingested_at = datetime.now()
        if events:
            rows = [
                (
                    event.ts,
                    event.sensor_id,
                    event.sensor_type,
                    float(event.value),
                    event.unit,
                    event.location,
                    1 if is_anomaly(event) else 0,
                    ingested_at,
                )
                for event in events
            ]
            self._client.insert(
                "sensor_events",
                rows,
                column_names=["ts", "sensor_id", "sensor_type", "value", "unit", "location", "is_anomaly", "ingested_at"],
            )

        if anomalies:
            rows = [
                (
                    event.ts,
                    event.sensor_id,
                    event.sensor_type,
                    float(event.value),
                    event.unit,
                    event.location,
                    1,
                    ingested_at,
                )
                for event in anomalies
            ]
            self._client.insert(
                "sensor_anomalies",
                rows,
                column_names=["ts", "sensor_id", "sensor_type", "value", "unit", "location", "is_anomaly", "ingested_at"],
            )


def main():
    load_dotenv(override=False)
    args = parse_args()
    settings = Settings()
    topic = args.topic or settings.kafka_topic

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=settings.kafka_bootstrap_servers,
        auto_offset_reset=args.auto_offset_reset,
        enable_auto_commit=True,
        group_id=args.group_id,
    )
    writer = ClickHouseWriter(settings)

    pending: list[SensorEvent] = []
    anomalies: list[SensorEvent] = []
    last_flush = time.monotonic()

    print(f"Consuming from {settings.kafka_bootstrap_servers} topic={topic} group={args.group_id}")

    try:
        while True:
            records = consumer.poll(timeout_ms=int(args.poll_timeout * 1000), max_records=args.batch_size)
            for msgs in records.values():
                for msg in msgs:
                    event = decode_event(msg.value)
                    if event is None:
                        continue
                    pending.append(event)
                    if is_anomaly(event):
                        anomalies.append(event)

            now = time.monotonic()
            should_flush = len(pending) >= args.batch_size or (pending and (now - last_flush) >= args.flush_interval)
            if should_flush:
                writer.insert_batch(pending, anomalies)
                pending.clear()
                anomalies.clear()
                last_flush = now
    except KeyboardInterrupt:
        pass
    finally:
        if pending:
            writer.insert_batch(pending, anomalies)
        consumer.close()


if __name__ == "__main__":
    main()
