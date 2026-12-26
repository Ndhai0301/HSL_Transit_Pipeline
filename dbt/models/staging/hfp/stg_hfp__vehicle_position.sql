
with source as (
    select * from {{ source('silver', 'vehicle_position') }}
),

renamed as (
    select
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
        lat,
        lon,
        loc                                           as location_source,
        spd                                           as speed_ms,
        hdg                                           as heading_deg,
        acc                                           as acceleration_ms2,
        dl                                            as delay_s,
        odo                                           as odometer_m,
        drst                                          as door_status,
        occu                                          as occupancy,
        next_stop                                     as next_stop_id
    from source
)

select * from renamed
