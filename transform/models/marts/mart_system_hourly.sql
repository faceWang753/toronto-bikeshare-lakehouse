-- System-wide view per hour: bikes available at stations, and how many
-- stations spent most of the hour empty or full.
select
    hour_start,
    count(*) as stations_observed,
    sum(avg_bikes_available) as bikes_available,
    sum(avg_ebikes_available) as ebikes_available,
    count(*) filter (where empty_seconds > 0.5 * observed_seconds) as stations_mostly_empty,
    count(*) filter (where full_seconds > 0.5 * observed_seconds) as stations_mostly_full
from {{ ref('fct_station_hourly') }}
group by hour_start
