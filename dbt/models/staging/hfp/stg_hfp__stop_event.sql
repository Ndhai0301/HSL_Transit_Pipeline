-- One row per ARR or DEP event from HFP, as parsed by Spark into silver.stop_event.
-- Columns are already typed there: this model only renames them and adds
-- vehicle_id and Helsinki local time. Timestamps are UTC (timestamptz).

with source as (
    select * from {{ source('silver', 'stop_event') }}
),

renamed as (
    select
        event_type,                                   -- 'ARR' or 'DEP'
        oper::text || '/' || veh::text                as vehicle_id,
        oper                                          as operator_id,
        veh                                           as vehicle_number,
        tst                                           as event_ts,
        tst at time zone '{{ var("local_tz") }}'      as event_local_ts,
        received_at,
        route,                                        -- HFP route variant, e.g. 1004H6
        desi                                          as route_short_name,
        dir,                                          -- 1/2 = GTFS direction_id + 1
        oday                                          as operating_day,
        start_time,                                   -- 'HH:MM', Helsinki time
        jrn                                           as journey_number,
        line                                          as line_number,
        stop_id,
        ttarr                                         as scheduled_arrival_ts,
        ttdep                                         as scheduled_departure_ts,
        dl                                            as delay_s,
        lat,
        lon,
        loc                                           as location_source,
        odo                                           as odometer_m,
        drst                                          as door_status
    from source
)

select * from renamed
