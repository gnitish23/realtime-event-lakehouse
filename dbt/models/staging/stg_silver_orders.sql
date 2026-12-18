-- Exact dedup on the business key, so it can be compared with the gold layer.
select
    order_id,
    quantity,
    unit_price,
    cast(event_time as timestamp) as event_time
from {{ source('lake', 'silver_orders') }}
qualify row_number() over (partition by order_id order by event_time) = 1
