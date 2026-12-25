
with source as (
    select * from {{ source('raw_gtfs', 'stops') }}
),

renamed as (
    select
        stop_id,
        nullif(trim(stop_code), '')       as stop_code,
        stop_name,
        nullif(trim(stop_desc), '')       as stop_desc,
        stop_lat::double precision        as stop_lat,
        stop_lon::double precision        as stop_lon,
        nullif(trim(zone_id), '')         as zone_id,
        nullif(trim(stop_url), '')        as stop_url,
        location_type::int                as location_type,
        -- ' ' (one space) in the feed when the stop has no station
        nullif(trim(parent_station), '')  as parent_station,
        wheelchair_boarding::int          as wheelchair_boarding,
        nullif(trim(platform_code), '')   as platform_code,
        vehicle_type::int                 as vehicle_type,
        nullif(trim(digistop_id), '')     as digistop_id,
        _feed_date                        as feed_date
    from source
)

select * from renamed
