select * from {{ ref('fct_close_approach') }}
where miss_distance_km is not null and miss_distance_km <= 0
