-- Time-weighted availability per station and hour.
--
-- A simple average of events would overweight busy minutes (many events) and
-- underweight quiet hours (few events). Instead each state interval is split
-- at hour boundaries and weighted by how many seconds it lasted.
with intervals as (
    select * from {{ ref('int_station_state_intervals') }}
),

bounds as (
    select
        date_trunc('hour', min(valid_from)) as first_hour,
        max(valid_to) as last_instant
    from intervals
),

hours as (
    select unnest(generate_series(first_hour, last_instant, interval 1 hour)) as hour_start
    from bounds
),

hour_slices as (
    select
        intervals.station_id,
        hours.hour_start,
        epoch(least(intervals.valid_to, hours.hour_start + interval 1 hour))
            - epoch(greatest(intervals.valid_from, hours.hour_start)) as seconds,
        intervals.num_bikes_available,
        intervals.num_ebikes_available,
        intervals.num_docks_available,
        intervals.is_empty,
        intervals.is_full
    from intervals
    join hours
        on intervals.valid_from < hours.hour_start + interval 1 hour
        and intervals.valid_to > hours.hour_start
)

select
    station_id,
    hour_start,
    sum(seconds) as observed_seconds,
    sum(seconds * num_bikes_available) / nullif(sum(seconds), 0) as avg_bikes_available,
    sum(seconds * num_ebikes_available) / nullif(sum(seconds), 0) as avg_ebikes_available,
    sum(seconds * num_docks_available) / nullif(sum(seconds), 0) as avg_docks_available,
    sum(case when is_empty then seconds else 0 end) as empty_seconds,
    sum(case when is_full then seconds else 0 end) as full_seconds
from hour_slices
group by station_id, hour_start
