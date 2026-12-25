with source as (
    select * from {{ source('raw_gtfs', 'trips') }}
),

renamed as (
    select
        trip_id,
        route_id,
        service_id,
        nullif(trim(trip_headsign), '')  as trip_headsign,
        direction_id::int                as direction_id,
        direction_id::int + 1            as hfp_dir,
        nullif(trim(shape_id), '')       as shape_id,
        wheelchair_accessible::int       as wheelchair_accessible,
        bikes_allowed::int               as bikes_allowed,
        -- HSL extension, not in the GTFS spec
        nullif(trim(max_delay), '')::int as max_delay,
        _feed_date                       as feed_date
    from source
)

select * from renamed
