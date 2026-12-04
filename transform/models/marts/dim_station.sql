-- Latest known metadata per station, with when it was first seen.
with snapshots as (
    select * from {{ ref('stg_station_information') }}
),

latest as (
    select
        *,
        row_number() over (partition by station_id order by snapshot_at desc) as recency
    from snapshots
)

select
    latest.station_id,
    latest.station_name,
    latest.lat,
    latest.lon,
    latest.capacity,
    latest.station_groups,
    latest.is_charging_station,
    latest.is_virtual_station,
    first_seen.first_seen_at,
    latest.snapshot_at as metadata_as_of
from latest
join (
    select station_id, min(snapshot_at) as first_seen_at
    from snapshots
    group by station_id
) as first_seen using (station_id)
where latest.recency = 1
