-- fct_station_hourly must have exactly one row per station and hour.
select station_id, hour_start, count(*) as rows_per_grain
from {{ ref('fct_station_hourly') }}
group by station_id, hour_start
having count(*) > 1
