-- Intervals of one station never overlap, so an hour can hold at most 3600
-- observed seconds, and empty or full time can never exceed observed time.
select *
from {{ ref('fct_station_hourly') }}
where observed_seconds > 3600 + 0.001
   or observed_seconds <= 0
   or empty_seconds > observed_seconds + 0.001
   or full_seconds > observed_seconds + 0.001
