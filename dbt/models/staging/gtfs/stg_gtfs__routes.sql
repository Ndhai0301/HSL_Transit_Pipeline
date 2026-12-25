with source as (
    select * from {{ source('raw_gtfs', 'routes') }}
),

renamed as (
    select
        route_id,
        nullif(trim(agency_id), '')         as agency_id,
        nullif(trim(route_short_name), '')  as route_short_name,
        nullif(trim(route_long_name), '')   as route_long_name,
        nullif(trim(route_desc), '')        as route_desc,
        route_type::int                     as route_type,
        nullif(trim(route_url), '')         as route_url,
        _feed_date                          as feed_date
    from source
)

select * from renamed
