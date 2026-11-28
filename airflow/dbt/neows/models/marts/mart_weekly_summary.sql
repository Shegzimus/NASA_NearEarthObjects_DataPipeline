select
    f.interval_start as week_start,
    count(*) as approaches,
    count(distinct f.asteroid_id) as asteroids,
    sum(case when d.is_hazardous then 1 else 0 end) as hazardous_approaches,
    min(f.miss_distance_ld) as closest_miss_ld,
    max(d.diameter_m_max) as largest_diameter_m,
    avg(f.velocity_km_s) as avg_velocity_km_s
from {{ ref('fct_close_approach') }} as f
join {{ ref('dim_asteroid') }} as d on d.asteroid_id = f.asteroid_id
group by f.interval_start
