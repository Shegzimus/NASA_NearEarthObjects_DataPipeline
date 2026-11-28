-- Grain check: one row per (asteroid, approach instant).
select asteroid_id, approach_ts_utc, count(*) as n
from {{ ref('fct_close_approach') }}
group by asteroid_id, approach_ts_utc
having count(*) > 1
