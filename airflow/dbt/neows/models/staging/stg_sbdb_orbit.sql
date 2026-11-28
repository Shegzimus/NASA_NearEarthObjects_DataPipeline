select
    spkid,
    full_name,
    designation,
    epoch_jd,
    e,
    a_au,
    i_deg,
    om_deg,
    w_deg,
    ma_deg,
    orbit_class,
    is_pha,
    snapshot_date
from {{ source('raw', 'sbdb_orbit') }}
