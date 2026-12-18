from datetime import date, datetime

import pytest

from lakehouse import backfill as B
from lakehouse.schemas import SILVER_CLICKS_SCHEMA, SILVER_ORDERS_SCHEMA, SILVER_PAYMENTS_SCHEMA


def _ts(s: str) -> datetime:
    return datetime.strptime(s, "%Y-%m-%d %H:%M:%S")


def _orders(spark, rows):
    # (order_id, quantity, unit_price, event_time)
    data = [(oid, "C1", "P1", qty, price, "created", _ts(t)) for oid, qty, price, t in rows]
    return spark.createDataFrame(data, SILVER_ORDERS_SCHEMA)


def _payments(spark, rows):
    # (payment_id, amount, status, event_time)
    data = [(pid, "o", amt, "upi", status, _ts(t)) for pid, amt, status, t in rows]
    return spark.createDataFrame(data, SILVER_PAYMENTS_SCHEMA)


def _clicks(spark, rows):
    # (event_id, page, event_time)
    data = [(eid, "s1", "C1", page, "view", _ts(t)) for eid, page, t in rows]
    return spark.createDataFrame(data, SILVER_CLICKS_SCHEMA)


def test_day_bounds_are_inclusive_of_both_dates():
    assert B.day_bounds(date(2026, 12, 8), date(2026, 12, 9)) == ("2026-12-08 00:00:00", "2026-12-10 00:00:00")
    assert B.day_bounds(date(2026, 12, 31), date(2026, 12, 31)) == ("2026-12-31 00:00:00", "2027-01-01 00:00:00")


def test_day_bounds_rejects_reversed_range():
    with pytest.raises(ValueError):
        B.day_bounds(date(2026, 12, 9), date(2026, 12, 8))


def test_recompute_counts_late_events_that_streaming_gold_would_drop(spark):
    # Both orders belong to the 10:00 minute; one arrived hours late but is present in silver.
    orders = _orders(spark, [("a", 1, 100.0, "2026-12-08 10:00:10"), ("late", 2, 50.0, "2026-12-08 10:00:40")])
    gold = B.recompute_gold(orders, _payments(spark, []), _clicks(spark, []), "2026-12-08 00:00:00", "2026-12-09 00:00:00")
    rows = gold["gold_revenue_per_minute"].collect()
    assert [(r["orders"], r["units"], r["revenue"]) for r in rows] == [(2, 3, 200.0)]


def test_recompute_removes_duplicates_that_slipped_past_the_streaming_watermark(spark):
    orders = _orders(
        spark,
        [
            ("a", 1, 100.0, "2026-12-08 10:00:10"),
            ("a", 1, 100.0, "2026-12-08 10:00:10"),  # duplicate delivered much later
            ("b", 1, 40.0, "2026-12-08 10:00:30"),
        ],
    )
    gold = B.recompute_gold(orders, _payments(spark, []), _clicks(spark, []), "2026-12-08 00:00:00", "2026-12-09 00:00:00")
    (row,) = gold["gold_revenue_per_minute"].collect()
    assert (row["orders"], row["revenue"]) == (2, 140.0)


def test_recompute_only_touches_the_requested_range(spark):
    orders = _orders(
        spark,
        [
            ("before", 1, 10.0, "2026-12-07 23:59:59"),
            ("in", 1, 20.0, "2026-12-08 00:00:00"),
            ("after", 1, 30.0, "2026-12-09 00:00:00"),
        ],
    )
    gold = B.recompute_gold(orders, _payments(spark, []), _clicks(spark, []), "2026-12-08 00:00:00", "2026-12-09 00:00:00")
    (row,) = gold["gold_revenue_per_minute"].collect()
    assert row["revenue"] == 20.0
    assert row["window_start"] == datetime(2026, 12, 8, 0, 0, 0)


def test_recompute_builds_all_three_gold_tables(spark):
    gold = B.recompute_gold(
        _orders(spark, [("a", 1, 10.0, "2026-12-08 10:00:10")]),
        _payments(spark, [("p1", 10.0, "success", "2026-12-08 10:00:20"), ("p2", 5.0, "failed", "2026-12-08 10:00:25")]),
        _clicks(spark, [("e1", "home", "2026-12-08 10:00:05"), ("e2", "home", "2026-12-08 10:00:06")]),
        "2026-12-08 00:00:00",
        "2026-12-09 00:00:00",
    )
    assert set(gold) == set(B.GOLD_TABLES)
    pay = {r["status"]: (r["payments"], r["amount"]) for r in gold["gold_payments_per_minute"].collect()}
    assert pay == {"success": (1, 10.0), "failed": (1, 5.0)}
    (views,) = gold["gold_page_views_per_minute"].collect()
    assert (views["page"], views["events"]) == ("home", 2)
