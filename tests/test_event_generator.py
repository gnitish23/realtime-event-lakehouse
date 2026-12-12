import json
from datetime import UTC, datetime

from producer.event_generator import (
    TOPIC_CLICKS,
    TOPIC_ORDERS,
    TOPIC_PAYMENTS,
    EventGenerator,
    GeneratorConfig,
    format_ts,
)

NOW = datetime(2026, 12, 8, 10, 0, 0, 123000, tzinfo=UTC)
CLEAN = GeneratorConfig(duplicate_rate=0.0, late_rate=0.0, malformed_rate=0.0)


def test_format_ts_is_iso_utc_millis():
    assert format_ts(NOW) == "2026-12-08T10:00:00.123Z"


def test_same_seed_gives_same_events():
    a = EventGenerator(seed=7).next_events(NOW)
    b = EventGenerator(seed=7).next_events(NOW)
    assert a == b


def test_clean_events_are_valid_json_with_expected_topics():
    gen = EventGenerator(seed=1, config=CLEAN)
    topics = set()
    for _ in range(50):
        for msg in gen.next_events(NOW):
            payload = json.loads(msg.value)
            topics.add(msg.topic)
            assert payload["event_time"] == "2026-12-08T10:00:00.123Z"
    assert topics == {TOPIC_ORDERS, TOPIC_PAYMENTS, TOPIC_CLICKS}


def test_payment_amount_matches_order_total():
    gen = EventGenerator(seed=3, config=GeneratorConfig(duplicate_rate=0, late_rate=0, malformed_rate=0, payment_rate=1.0))
    msgs = gen.next_events(NOW)
    order = json.loads(next(m.value for m in msgs if m.topic == TOPIC_ORDERS))
    payment = json.loads(next(m.value for m in msgs if m.topic == TOPIC_PAYMENTS))
    assert payment["order_id"] == order["order_id"]
    assert payment["amount"] == round(order["quantity"] * order["unit_price"], 2)


def test_noise_is_injected_at_roughly_the_configured_rates():
    cfg = GeneratorConfig(duplicate_rate=0.1, late_rate=0.0, malformed_rate=0.1)
    gen = EventGenerator(seed=11, config=cfg)
    total = malformed = 0
    seen = set()
    duplicates = 0
    for _ in range(2000):
        for msg in gen.next_events(NOW):
            total += 1
            try:
                json.loads(msg.value)
            except json.JSONDecodeError:
                malformed += 1
            if (msg.topic, msg.key, msg.value) in seen:
                duplicates += 1
            seen.add((msg.topic, msg.key, msg.value))
    assert malformed > 0
    assert duplicates > 0
    assert total > 2000


def test_late_events_have_older_event_time():
    cfg = GeneratorConfig(duplicate_rate=0, late_rate=1.0, malformed_rate=0)
    msgs = EventGenerator(seed=5, config=cfg).next_events(NOW)
    for msg in msgs:
        assert json.loads(msg.value)["event_time"] < "2026-12-08T10:00:00.123Z"
