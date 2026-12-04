select
    station_id,
    snapshot_at,
    trim(name) as station_name,
    lat,
    lon,
    capacity,
    station_groups,
    is_charging_station,
    is_virtual_station
from {{ source('raw', 'station_information') }}
