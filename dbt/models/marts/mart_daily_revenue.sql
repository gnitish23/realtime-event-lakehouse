select
    cast(window_start as date) as order_date,
    sum(orders) as orders,
    sum(units) as units,
    round(sum(revenue), 2) as revenue,
    round(sum(revenue) / nullif(sum(orders), 0), 2) as avg_order_value
from {{ ref('stg_revenue_per_minute') }}
group by 1
