"""Runtime settings, read from environment variables with sensible defaults."""
from __future__ import annotations

import os
from dataclasses import dataclass

TOPIC_ORDERS = "orders"
TOPIC_PAYMENTS = "payments"
TOPIC_CLICKS = "clickstream"
ALL_TOPICS = (TOPIC_ORDERS, TOPIC_PAYMENTS, TOPIC_CLICKS)


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = "localhost:29092"
    lake_path: str = "/lakehouse"
    trigger_seconds: int = 10
    starting_offsets: str = "earliest"
    max_offsets_per_trigger: int = 5000
    silver_watermark: str = "5 minutes"
    gold_watermark: str = "2 minutes"
    gold_window: str = "1 minute"

    @classmethod
    def from_env(cls) -> Settings:
        return cls(
            kafka_bootstrap=os.getenv("KAFKA_BOOTSTRAP", cls.kafka_bootstrap),
            lake_path=os.getenv("LAKE_PATH", cls.lake_path),
            trigger_seconds=int(os.getenv("TRIGGER_SECONDS", cls.trigger_seconds)),
            starting_offsets=os.getenv("STARTING_OFFSETS", cls.starting_offsets),
            max_offsets_per_trigger=int(
                os.getenv("MAX_OFFSETS_PER_TRIGGER", cls.max_offsets_per_trigger)
            ),
            silver_watermark=os.getenv("SILVER_WATERMARK", cls.silver_watermark),
            gold_watermark=os.getenv("GOLD_WATERMARK", cls.gold_watermark),
            gold_window=os.getenv("GOLD_WINDOW", cls.gold_window),
        )

    def table_path(self, name: str) -> str:
        return f"{self.lake_path}/tables/{name}"

    def checkpoint_path(self, name: str) -> str:
        return f"{self.lake_path}/_checkpoints/{name}"
