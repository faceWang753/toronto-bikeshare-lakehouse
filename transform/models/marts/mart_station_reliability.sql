-- How often each station leaves riders without a bike (empty) or without a
-- dock (full), over the last 7 days of observations.
--
-- availability_changes counts how many times the station's bike or dock count
-- changed in that period. A station that was empty the whole time and never
-- changed is more likely out of service than in demand.
with hourly as (
    select * from {{ ref('fct_station_hourly') }}
),

window_start as (
    select max(hour_start) - interval 7 day as since from hourly
),

recent as (
    select hourly.*
    from hourly
    cross join window_start
    where hourly.hour_start >= window_start.since
),

steps as (
    select
        intervals.station_id,
        intervals.num_bikes_available != lag(intervals.num_bikes_available) over station_order
            or intervals.num_docks_available != lag(intervals.num_docks_available) over station_order
            as changed
    from {{ ref('int_station_state_intervals') }} as intervals
    cross join window_start
    where intervals.valid_to > window_start.since
    window station_order as (
        partition by intervals.station_id order by intervals.valid_from, intervals.valid_to
    )
),

changes as (
    select station_id, count(*) filter (where changed) as availability_changes
    from steps
    group by station_id
)

select
    recent.station_id,
    dim.station_name,
    dim.lat,
    dim.lon,
    dim.capacity,
    dim.station_groups,
    sum(recent.observed_seconds) / 3600.0 as observed_hours,
    sum(recent.empty_seconds) / nullif(sum(recent.observed_seconds), 0) as pct_time_empty,
    sum(recent.full_seconds) / nullif(sum(recent.observed_seconds), 0) as pct_time_full,
    sum(recent.observed_seconds * recent.avg_bikes_available)
        / nullif(sum(recent.observed_seconds), 0) as avg_bikes_available,
    coalesce(changes.availability_changes, 0) as availability_changes
from recent
left join {{ ref('dim_station') }} as dim using (station_id)
left join changes using (station_id)
group by all
