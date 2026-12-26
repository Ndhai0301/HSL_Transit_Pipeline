-- Every ARR/DEP stop_id must exist in the GTFS stops, except on non-revenue runs
-- (seed non_revenue_routes), which use stops that are not in GTFS.
-- Returns the stop events that break the rule; the test passes when it returns none.

select
    e.event_type,
    e.vehicle_id,
    e.event_ts,
    e.route,
    e.stop_id
from {{ ref('stg_hfp__stop_event') }} as e
left join {{ ref('stg_gtfs__stops') }} as s
    on s.stop_id = e.stop_id
where s.stop_id is null
  and e.route not in (select route from {{ ref('non_revenue_routes') }})
