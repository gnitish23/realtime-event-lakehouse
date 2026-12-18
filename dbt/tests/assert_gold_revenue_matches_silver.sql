{{ config(severity=var('reconcile_severity', 'warn')) }}
-- Reconciliation: gold revenue per minute must equal revenue recomputed from deduplicated silver.
-- After a backfill this must hold exactly (the DAG runs it with severity=error). On a purely
-- streaming lake it can legitimately warn: events later than the gold watermark are not in gold.
with silver as (
    select
        date_trunc('minute', event_time) as window_start,
        count(*) as orders,
        sum(quantity * unit_price) as revenue
    from {{ ref('stg_silver_orders') }}
    where true
    {% if var('start_date', none) %} and event_time >= cast('{{ var("start_date") }}' as date) {% endif %}
    {% if var('end_date', none) %} and event_time < cast('{{ var("end_date") }}' as date) + interval 1 day {% endif %}
    group by 1
),
gold as (
    select window_start, orders, revenue
    from {{ ref('stg_revenue_per_minute') }}
    where true
    {% if var('start_date', none) %} and window_start >= cast('{{ var("start_date") }}' as date) {% endif %}
    {% if var('end_date', none) %} and window_start < cast('{{ var("end_date") }}' as date) + interval 1 day {% endif %}
)
select
    coalesce(s.window_start, g.window_start) as window_start,
    s.orders as silver_orders,
    g.orders as gold_orders,
    s.revenue as silver_revenue,
    g.revenue as gold_revenue
from silver s
full outer join gold g using (window_start)
where coalesce(s.orders, 0) <> coalesce(g.orders, 0)
   or abs(coalesce(s.revenue, 0) - coalesce(g.revenue, 0)) > 0.01
