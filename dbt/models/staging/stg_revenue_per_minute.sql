select
    cast(window_start as timestamp) as window_start,
    cast(window_end as timestamp) as window_end,
    orders,
    units,
    revenue
from {{ source('lake', 'gold_revenue_per_minute') }}
