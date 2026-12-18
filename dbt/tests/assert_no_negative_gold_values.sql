-- Any row returned is a failure: gold metrics can never be negative or empty.
select 'revenue' as metric, window_start from {{ ref('stg_revenue_per_minute') }} where revenue < 0 or orders <= 0
union all
select 'payments', window_start from {{ ref('stg_payments_per_minute') }} where amount < 0 or payments <= 0
union all
select 'page_views', window_start from {{ ref('stg_page_views_per_minute') }} where events <= 0
