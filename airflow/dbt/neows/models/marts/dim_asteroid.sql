-- One row per asteroid: latest physical attributes seen in NeoWs + orbital elements from JPL SBDB
-- (joined on provisional designation, which survives renumbering; NeoWs ids are not SPK-IDs).
with latest as (
    select
        *,
        row_number() over (partition by asteroid_id order by interval_start desc) as rn
    from {{ ref('stg_neo_observation') }}
),

seen as (
    select
        asteroid_id,
        min(interval_start) as first_seen_week,
        max(interval_start) as last_seen_week
    from {{ ref('stg_neo_observation') }}
    group by asteroid_id
),

obs as (
    select * from latest where rn = 1
)

select
    obs.asteroid_id,
    obs.name,
    obs.designation,
    obs.jpl_url,
    obs.absolute_magnitude_h,
    obs.is_hazardous,
    obs.is_sentry,
    obs.diameter_km_min * 1000 as diameter_m_min,
    obs.diameter_km_max * 1000 as diameter_m_max,
    (obs.diameter_km_min + obs.diameter_km_max) / 2 * 1000 as diameter_m_mean,
    seen.first_seen_week,
    seen.last_seen_week,
    orbit.orbit_class,
    orbit.epoch_jd,
    orbit.e,
    orbit.a_au,
    orbit.i_deg,
    orbit.om_deg,
    orbit.w_deg,
    orbit.ma_deg,
    orbit.epoch_jd is not null as has_orbit
from obs
join seen on seen.asteroid_id = obs.asteroid_id
left join {{ ref('stg_sbdb_orbit') }} as orbit on orbit.designation = obs.designation
