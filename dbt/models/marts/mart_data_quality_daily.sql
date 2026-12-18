-- How many records the streaming job quarantined, by day, topic and reason.
select
    cast(kafka_timestamp as date) as event_date,
    topic,
    reason,
    count(*) as quarantined_records
from {{ ref('stg_quarantine_events') }}
group by 1, 2, 3
