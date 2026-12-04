-- Turn state-change events into intervals: each state holds from its report
-- time until the station's next event. The last interval of each station is
-- closed at the observation horizon (the newest feed timestamp seen), never
-- extended into the future.
with events as (
    select * from {{ ref('stg_station_status') }}
),

horizon as (
    select max(feed_updated) as observed_until from events
),

ordered as (
    select
        events.*,
        lead(last_reported) over (
            partition by station_id order by last_reported, ingested_at, event_id
        ) as next_reported
    from events
)

select
    ordered.station_id,
    ordered.event_id,
    ordered.last_reported as valid_from,
    coalesce(ordered.next_reported, horizon.observed_until) as valid_to,
    ordered.num_bikes_available,
    ordered.num_ebikes_available,
    ordered.num_docks_available,
    ordered.is_installed,
    ordered.is_renting,
    ordered.is_returning,
    ordered.num_bikes_available = 0 and ordered.is_renting as is_empty,
    ordered.num_docks_available = 0 and ordered.is_returning as is_full
from ordered
cross join horizon
where coalesce(ordered.next_reported, horizon.observed_until) > ordered.last_reported
