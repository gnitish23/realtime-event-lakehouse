select
    cast(window_start as timestamp) as window_start,
    cast(window_end as timestamp) as window_end,
    page,
    events
from {{ source('lake', 'gold_page_views_per_minute') }}
