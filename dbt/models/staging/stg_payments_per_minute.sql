select
    cast(window_start as timestamp) as window_start,
    cast(window_end as timestamp) as window_end,
    status,
    payments,
    amount
from {{ source('lake', 'gold_payments_per_minute') }}
