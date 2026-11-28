-- One row per (asteroid, approach instant). A rerun of a weekly interval replaces its rows in raw,
-- but the dedup below also protects against overlapping intervals.
with ranked as (
    select
        *,
        row_number() over (
            partition by asteroid_id, approach_ts_utc
            order by interval_start desc
        ) as rn
    from {{ source('raw', 'close_approach') }}
    where asteroid_id is not null and approach_ts_utc is not null
)

select
    asteroid_id,
    interval_start,
    approach_ts_utc,
    approach_date,
    orbiting_body,
    velocity_km_s,
    miss_distance_km,
    miss_distance_au,
    miss_distance_ld
from ranked
where rn = 1
