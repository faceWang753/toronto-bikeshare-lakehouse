-- Every interval lies inside the time the feed was watched. A station that
-- stopped reporting before collection started must not contribute the
-- unobserved time in between.
with window_bounds as (
    select
        min(feed_updated) as observed_since,
        max(feed_updated) as observed_until
    from {{ ref('stg_station_status') }}
)

select intervals.*
from {{ ref('int_station_state_intervals') }} as intervals
cross join window_bounds
where intervals.valid_from < window_bounds.observed_since
    or intervals.valid_to > window_bounds.observed_until
    or intervals.valid_to <= intervals.valid_from
