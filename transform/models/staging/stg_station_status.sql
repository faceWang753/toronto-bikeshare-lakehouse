-- Deduplicate the at-least-once stream: keep the first copy of each event.
with ranked as (
    select
        *,
        row_number() over (partition by event_id order by ingested_at) as copy_number
    from {{ source('raw', 'station_status') }}
)

select
    event_id,
    station_id,
    last_reported,
    feed_updated,
    ingested_at,
    num_bikes_available,
    num_ebikes_available,
    greatest(num_bikes_available - num_ebikes_available, 0) as num_classic_bikes_available,
    num_bikes_disabled,
    num_docks_available,
    num_docks_disabled,
    is_installed,
    is_renting,
    is_returning,
    status
from ranked
where copy_number = 1
