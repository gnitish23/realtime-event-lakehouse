select
    cast(window_start as date) as payment_date,
    sum(case when status = 'success' then payments else 0 end) as successful_payments,
    sum(case when status = 'failed' then payments else 0 end) as failed_payments,
    round(
        sum(case when status = 'success' then payments else 0 end) * 1.0 / nullif(sum(payments), 0), 4
    ) as success_rate,
    round(sum(case when status = 'success' then amount else 0 end), 2) as successful_amount
from {{ ref('stg_payments_per_minute') }}
group by 1
