-- Turn state-change events into intervals: each state holds from its report
-- time until the station's next event. Intervals are clipped to the time the
-- feed was actually watched: a station that last reported days before
-- collection started would otherwise claim those unobserved days, and the last
-- interval of each station is closed at the newest feed timestamp seen.
--
-- Stations that had already been silent for more than a day when collection
-- started, and never reported during it, are left out. The feed still lists
-- them with their last counts, sometimes from months ago, so what they hold
-- now is not known and counting them as empty or available would be a guess.
with events as (
    select * from {{ ref('stg_station_status') }}
),

horizon as (
    select
        min(feed_updated) as observed_since,
        max(feed_updated) as observed_until
    from events
),

reporting as (
    select events.station_id
    from events
    cross join horizon
    group by events.station_id, horizon.observed_since
    having max(events.last_reported) >= horizon.observed_since - interval 24 hour
),

ordered as (
    select
        events.*,
        lead(last_reported) over (
            partition by station_id order by last_reported, ingested_at, event_id
        ) as next_reported
    from events
    where station_id in (select station_id from reporting)
)

select
    ordered.station_id,
    ordered.event_id,
    greatest(ordered.last_reported, horizon.observed_since) as valid_from,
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
where coalesce(ordered.next_reported, horizon.observed_until)
    > greatest(ordered.last_reported, horizon.observed_since)
