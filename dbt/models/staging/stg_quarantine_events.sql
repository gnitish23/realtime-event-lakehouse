select
    topic,
    reason,
    raw_value,
    cast(kafka_timestamp as timestamp) as kafka_timestamp
from {{ source('lake', 'quarantine_events') }}
