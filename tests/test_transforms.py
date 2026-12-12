import json
from datetime import datetime

import pytest

from lakehouse import transforms as T
from lakehouse.schemas import BRONZE_SCHEMA

TS = datetime(2026, 12, 8, 10, 0, 5)


def _bronze(spark, rows):
    data = [(topic, 0, i, TS, "k", value, TS) for i, (topic, value) in enumerate(rows)]
    return spark.createDataFrame(data, BRONZE_SCHEMA)


def _order(**overrides):
    base = {
        "order_id": "ord-1", "customer_id": "C1", "product_id": "P100",
        "quantity": 2, "unit_price": 100.0, "status": "created",
        "event_time": "2026-12-08T10:00:10.000Z",
    }
    base.update(overrides)
    return json.dumps(base)


def _payment(**overrides):
    base = {
        "payment_id": "pay-1", "order_id": "ord-1", "amount": 200.0,
        "method": "upi", "status": "success", "event_time": "2026-12-08T10:00:20.000Z",
    }
    base.update(overrides)
    return json.dumps(base)


def test_valid_order_goes_to_silver_with_typed_timestamp(spark):
    df = _bronze(spark, [("orders", _order())])
    rows = T.silver_orders(df).collect()
    assert len(rows) == 1
    assert rows[0]["order_id"] == "ord-1"
    assert rows[0]["quantity"] == 2
    assert rows[0]["event_time"] == datetime(2026, 12, 8, 10, 0, 10)


def test_invalid_records_are_quarantined_not_dropped(spark):
    df = _bronze(
        spark,
        [
            ("orders", _order()),                       # valid
            ("orders", "{not valid json"),              # malformed
            ("orders", _order(quantity=-1)),            # rule violation
            ("orders", _order(order_id=None)),          # missing id
            ("payments", _payment(amount=-5.0)),        # rule violation
            ("payments", _payment(status="refunded")),  # rule violation
            ("payments", _payment()),                   # valid
        ],
    )
    assert T.silver_orders(df).count() == 1
    assert T.silver_payments(df).count() == 1

    quarantined = {(r["topic"], r["reason"]): r["count"] for r in T.quarantine_events(df).groupBy("topic", "reason").count().collect()}
    assert quarantined[("orders", "malformed_or_missing_fields")] == 2
    assert quarantined[("orders", "rule_violation")] == 1
    assert quarantined[("payments", "rule_violation")] == 2


def test_every_record_is_either_silver_or_quarantine(spark):
    rows = [("orders", _order(order_id=f"o{i}")) for i in range(5)]
    rows += [("orders", _order(quantity=None)), ("orders", "garbage")]
    df = _bronze(spark, rows)
    assert T.silver_orders(df).count() + T.quarantine_events(df).count() == len(rows)


def test_revenue_per_window_aggregates_per_minute(spark):
    rows = [
        ("orders", _order(order_id="a", quantity=1, unit_price=100.0, event_time="2026-12-08T10:00:10.000Z")),
        ("orders", _order(order_id="b", quantity=2, unit_price=50.0, event_time="2026-12-08T10:00:40.000Z")),
        ("orders", _order(order_id="c", quantity=3, unit_price=10.0, event_time="2026-12-08T10:01:05.000Z")),
    ]
    orders = T.silver_orders(_bronze(spark, rows))
    out = T.revenue_per_window(orders, "2 minutes", "1 minute").orderBy("window_start").collect()
    assert [(r["orders"], r["units"], r["revenue"]) for r in out] == [(2, 3, 200.0), (1, 3, 30.0)]


def test_payments_per_window_splits_by_status(spark):
    rows = [
        ("payments", _payment(payment_id="p1", status="success", amount=100.0)),
        ("payments", _payment(payment_id="p2", status="failed", amount=40.0)),
        ("payments", _payment(payment_id="p3", status="success", amount=60.0)),
    ]
    payments = T.silver_payments(_bronze(spark, rows))
    out = {r["status"]: (r["payments"], r["amount"]) for r in T.payments_per_window(payments, "2 minutes", "1 minute").collect()}
    assert out == {"success": (2, 160.0), "failed": (1, 40.0)}


@pytest.mark.parametrize("topic", ["orders", "payments", "clickstream"])
def test_empty_input_produces_empty_outputs(spark, topic):
    df = _bronze(spark, [])
    assert T.quarantine_events(df).count() == 0
