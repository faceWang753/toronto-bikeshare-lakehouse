{{ config(severity='warn') }}
-- Bikes plus docks (available and disabled) should not exceed the station's
-- capacity. Real feeds break this occasionally (e.g. during a capacity change),
-- so it warns instead of failing the build; the count is worth watching.
select s.event_id, s.station_id, s.last_reported, d.capacity,
       s.num_bikes_available + s.num_bikes_disabled
       + s.num_docks_available + s.num_docks_disabled as occupied_and_free
from {{ ref('stg_station_status') }} as s
join {{ ref('dim_station') }} as d using (station_id)
where s.num_bikes_available + s.num_bikes_disabled
      + s.num_docks_available + s.num_docks_disabled > d.capacity
