"""Kafka producer entry point: streams synthetic events to the three topics."""
from __future__ import annotations

import logging
import os
import signal
import time
from datetime import UTC, datetime

from confluent_kafka import Producer

from producer.event_generator import EventGenerator, GeneratorConfig

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
log = logging.getLogger("producer")

_running = True


def _stop(*_args) -> None:
    global _running
    _running = False


def _delivery_report(err, _msg) -> None:
    if err is not None:
        log.error("Delivery failed: %s", err)


def run() -> None:
    bootstrap = os.getenv("KAFKA_BOOTSTRAP", "localhost:29092")
    orders_per_sec = float(os.getenv("EVENTS_PER_SEC", "5"))
    max_orders = int(os.getenv("MAX_ORDERS", "0"))  # 0 = run until stopped
    seed = int(os.getenv("SEED", "42"))
    config = GeneratorConfig(
        duplicate_rate=float(os.getenv("DUPLICATE_RATE", "0.02")),
        late_rate=float(os.getenv("LATE_RATE", "0.03")),
        malformed_rate=float(os.getenv("MALFORMED_RATE", "0.01")),
    )

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    producer = Producer(
        {
            "bootstrap.servers": bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 50,
        }
    )
    generator = EventGenerator(seed=seed, config=config)
    log.info("Producing to %s at ~%s orders/sec (seed=%s)", bootstrap, orders_per_sec, seed)

    sent_orders = 0
    interval = 1.0 / orders_per_sec
    while _running and (max_orders == 0 or sent_orders < max_orders):
        started = time.monotonic()
        for message in generator.next_events(datetime.now(UTC)):
            try:
                producer.produce(
                    message.topic,
                    key=message.key,
                    value=message.value,
                    on_delivery=_delivery_report,
                )
            except BufferError:
                producer.poll(1)
        producer.poll(0)
        sent_orders += 1
        if sent_orders % 100 == 0:
            log.info("Sent %s orders (plus related events)", sent_orders)
        time.sleep(max(0.0, interval - (time.monotonic() - started)))

    log.info("Flushing producer")
    producer.flush(10)


if __name__ == "__main__":
    run()
