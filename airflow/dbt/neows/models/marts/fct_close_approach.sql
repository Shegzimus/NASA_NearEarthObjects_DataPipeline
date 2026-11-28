{{ config(
    partition_by={'field': 'approach_date', 'data_type': 'date', 'granularity': 'month'} if target.type == 'bigquery' else none,
    cluster_by=['asteroid_id'] if target.type == 'bigquery' else none
) }}

select
    asteroid_id,
    approach_ts_utc,
    approach_date,
    interval_start,
    orbiting_body,
    velocity_km_s,
    miss_distance_km,
    miss_distance_au,
    miss_distance_ld
from {{ ref('stg_close_approach') }}
