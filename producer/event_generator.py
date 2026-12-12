"""Synthetic e-commerce event generator.

Produces orders, payments and clickstream events and deliberately injects the
problems a real stream has: duplicates, late events and malformed records.
Kept free of Kafka imports so it can be unit tested on its own.
"""
from __future__ import annotations

import json
import random
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

TOPIC_ORDERS = "orders"
TOPIC_PAYMENTS = "payments"
TOPIC_CLICKS = "clickstream"

PRODUCTS = {
    "P100": 799.0,
    "P101": 1299.0,
    "P102": 249.0,
    "P103": 4999.0,
    "P104": 1999.0,
    "P105": 599.0,
    "P106": 8999.0,
    "P107": 349.0,
}
PAGES = ["home", "search", "product", "cart", "checkout"]
ACTIONS = ["view", "click", "scroll", "add_to_cart"]
PAYMENT_METHODS = ["upi", "card", "netbanking", "wallet"]


@dataclass(frozen=True)
class GeneratorConfig:
    num_customers: int = 500
    duplicate_rate: float = 0.02
    late_rate: float = 0.03
    malformed_rate: float = 0.01
    max_late_seconds: int = 300
    payment_failure_rate: float = 0.08
    payment_rate: float = 0.95


@dataclass(frozen=True)
class Message:
    topic: str
    key: str
    value: str


def format_ts(ts: datetime) -> str:
    """ISO-8601 UTC with millisecond precision, e.g. 2026-12-08T10:00:00.123Z."""
    return ts.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts.microsecond // 1000:03d}Z"


class EventGenerator:
    def __init__(self, seed: int = 42, config: GeneratorConfig | None = None):
        self._rng = random.Random(seed)
        self._cfg = config or GeneratorConfig()

    # ----- helpers -------------------------------------------------------
    def _id(self, prefix: str) -> str:
        return f"{prefix}-{self._rng.getrandbits(48):012x}"

    def _customer(self) -> str:
        return f"C{self._rng.randint(1, self._cfg.num_customers):05d}"

    def _event_time(self, now: datetime) -> datetime:
        """Most events are on time; a few arrive late (event time in the past)."""
        if self._rng.random() < self._cfg.late_rate:
            return now - timedelta(seconds=self._rng.randint(30, self._cfg.max_late_seconds))
        return now

    def _corrupt(self, payload: dict) -> str:
        """Return a broken version of the payload (bad JSON, missing id or bad value)."""
        kind = self._rng.choice(["bad_json", "missing_id", "bad_value"])
        if kind == "bad_json":
            return "{not valid json"
        broken = dict(payload)
        if kind == "missing_id":
            for key in ("order_id", "payment_id", "event_id"):
                broken.pop(key, None)
        else:
            if "quantity" in broken:
                broken["quantity"] = -1
            elif "amount" in broken:
                broken["amount"] = -50.0
            else:
                broken["page"] = None
        return json.dumps(broken)

    def _message(self, topic: str, key: str, payload: dict) -> Message:
        if self._rng.random() < self._cfg.malformed_rate:
            return Message(topic, key, self._corrupt(payload))
        return Message(topic, key, json.dumps(payload))

    # ----- public API ----------------------------------------------------
    def next_events(self, now: datetime) -> list[Message]:
        """One order, usually its payment, and a few clicks, with noise injected."""
        messages: list[Message] = []
        cfg = self._cfg

        customer = self._customer()
        product_id = self._rng.choice(list(PRODUCTS))
        quantity = self._rng.randint(1, 4)
        order_id = self._id("ord")
        order = {
            "order_id": order_id,
            "customer_id": customer,
            "product_id": product_id,
            "quantity": quantity,
            "unit_price": PRODUCTS[product_id],
            "status": "created",
            "event_time": format_ts(self._event_time(now)),
        }
        messages.append(self._message(TOPIC_ORDERS, customer, order))

        if self._rng.random() < cfg.payment_rate:
            failed = self._rng.random() < cfg.payment_failure_rate
            payment = {
                "payment_id": self._id("pay"),
                "order_id": order_id,
                "amount": round(quantity * PRODUCTS[product_id], 2),
                "method": self._rng.choice(PAYMENT_METHODS),
                "status": "failed" if failed else "success",
                "event_time": format_ts(self._event_time(now)),
            }
            messages.append(self._message(TOPIC_PAYMENTS, order_id, payment))

        session = self._id("sess")
        for _ in range(self._rng.randint(2, 4)):
            click = {
                "event_id": self._id("evt"),
                "session_id": session,
                "customer_id": customer,
                "page": self._rng.choice(PAGES),
                "action": self._rng.choice(ACTIONS),
                "event_time": format_ts(self._event_time(now)),
            }
            messages.append(self._message(TOPIC_CLICKS, session, click))

        # Duplicates: re-deliver the identical message (at-least-once delivery).
        duplicates = [m for m in messages if self._rng.random() < cfg.duplicate_rate]
        return messages + duplicates
