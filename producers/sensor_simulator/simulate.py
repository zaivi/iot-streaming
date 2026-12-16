import argparse
from datetime import UTC, datetime
import json
import logging
import math
import os
import random
import signal
from threading import Event
import time
from uuid import uuid4

from confluent_kafka import Producer


TOPIC = "telemetry.raw"
SENSORS = (
    ("temperature", "celsius", 65, 2),
    ("pressure", "bar", 6, 0.3),
    ("flow", "liters_per_minute", 25, 1),
    ("vibration", "mm_per_second", 3, 0.4),
    ("power", "kilowatts", 8, 0.5),
)


def utc_timestamp(epoch):
    return datetime.fromtimestamp(epoch, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


class SensorProducer:
    def __init__(self, bootstrap_servers):
        self.producer = Producer({
            "bootstrap.servers": bootstrap_servers,
            "enable.idempotence": True,
            "delivery.timeout.ms": 10000,
            "partitioner": "murmur2_random",
        })
        self.session_id = uuid4().hex
        self.sequence = 0
        self.delivery_error = None

    def send(self, factory, machine, sensor_type, unit, value, event_time):
        self.sequence += 1
        record = {
            "event_id": f"{self.session_id}-{self.sequence}",
            "factory_id": factory,
            "machine_id": machine,
            "sensor_id": f"{sensor_type}-01",
            "sensor_type": sensor_type,
            "event_time": utc_timestamp(event_time),
            "ingestion_time": utc_timestamp(time.time()),
            "value": value,
            "unit": unit,
            "sequence_number": self.sequence,
            "quality": "GOOD",
            "schema_version": 1,
        }
        while True:
            self.poll(0)
            try:
                self.producer.produce(
                    TOPIC, key=f"{factory}/{machine}", value=json.dumps(record, allow_nan=False),
                    on_delivery=self.on_delivery,
                )
                return
            except BufferError:
                self.poll(0.2)

    def on_delivery(self, error, _message):
        if error is not None and self.delivery_error is None:
            self.delivery_error = error

    def poll(self, timeout):
        self.producer.poll(timeout)
        self.check_delivery()

    def flush(self):
        pending = self.producer.flush(12)
        self.check_delivery()
        if pending:
            raise RuntimeError(f"Kafka delivery timed out with {pending} pending readings")

    def check_delivery(self):
        if self.delivery_error is not None:
            raise RuntimeError(f"Kafka delivery failed: {self.delivery_error}")


def simulate(producer, factories, machines, interval, seed, stopped):
    noise = random.Random(seed)
    schedule = time.monotonic()
    logging.info("Publishing readings for %d factories and %d machines per factory", factories, machines)
    while not stopped.is_set():
        event_time = time.time()
        for factory in range(1, factories + 1):
            for machine in range(1, machines + 1):
                for sensor, unit, baseline, deviation in SENSORS:
                    trend = math.sin(event_time / 30 + machine) * deviation
                    value = round(noise.gauss(baseline + trend, deviation / 2), 3)
                    producer.send(f"factory-{factory:02}", f"machine-{machine:02}", sensor, unit, value, event_time)
        schedule += interval
        while not stopped.is_set() and (remaining := schedule - time.monotonic()) > 0:
            producer.poll(min(remaining, 0.25))


def publish_fixture(producer, factory, stopped):
    # Publish the one-second reorder on a single Kafka partition without moving the live watermark into the future.
    base = (int(time.time()) // 10 + 1) * 10
    for send_offset, event_offset, value in ((1, 1, 20), (8, 8, 40), (8, 7, 30),
                                             (10, 10, 50), (14, 14, 70), (23, 23, 80), (27, 2, 999)):
        if stopped.wait(max(0, base + send_offset - time.time())):
            raise SystemExit("Fixture interrupted")
        producer.send(factory, "machine-01", "temperature", "celsius", value, base + event_offset)
    producer.flush()
    print(base)


def main():
    parser = argparse.ArgumentParser(description="Publish synthetic factory sensor readings to Kafka")
    parser.add_argument("--factories", type=int, default=3)
    parser.add_argument("--machines", type=int, default=10)
    parser.add_argument("--interval", type=float, default=1, help="seconds between readings from each sensor")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--fixture", metavar="FACTORY_ID", help="publish a deterministic two-window test")
    args = parser.parse_args()
    if args.factories < 1 or args.machines < 1 or not math.isfinite(args.interval) or args.interval <= 0:
        parser.error("factories, machines and interval must be positive")

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    stopped = Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda _signum, _frame: stopped.set())
    producer = SensorProducer(os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"))
    if args.fixture:
        publish_fixture(producer, args.fixture, stopped)
    else:
        simulate(producer, args.factories, args.machines, args.interval, args.seed, stopped)
        producer.flush()


if __name__ == "__main__":
    main()
