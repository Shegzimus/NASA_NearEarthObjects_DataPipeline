-- NEO flyby speeds relative to Earth are a few km/s to ~70 km/s.
select * from {{ ref('fct_close_approach') }}
where velocity_km_s is not null and (velocity_km_s <= 0 or velocity_km_s > 100)
