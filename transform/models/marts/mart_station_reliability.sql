-- How often each station leaves riders without a bike (empty) or without a
-- dock (full), over the last 7 days of observations.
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
        / nullif(sum(recent.observed_seconds), 0) as avg_bikes_available
from recent
left join {{ ref('dim_station') }} as dim using (station_id)
group by all
