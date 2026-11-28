select
    asteroid_id,
    interval_start,
    name,
    designation,
    nasa_jpl_url as jpl_url,
    absolute_magnitude_h,
    is_potentially_hazardous as is_hazardous,
    is_sentry_object as is_sentry,
    diameter_km_min,
    diameter_km_max
from {{ source('raw', 'neo_observation') }}
where asteroid_id is not null
