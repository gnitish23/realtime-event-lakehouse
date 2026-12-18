select window_start, window_end
from {{ ref('stg_revenue_per_minute') }}
where window_end - window_start <> interval 1 minute
