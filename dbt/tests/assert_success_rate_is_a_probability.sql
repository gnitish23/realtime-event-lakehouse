select payment_date, success_rate
from {{ ref('mart_payment_success_daily') }}
where success_rate < 0 or success_rate > 1
