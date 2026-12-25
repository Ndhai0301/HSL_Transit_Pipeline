with source as (
    select * from {{ source('raw_gtfs', 'trip_start') }}
),

renamed as (
    select
        trip_id,
        first_stop_id,
        first_departure,
        {{ gtfs_time_to_seconds('first_departure') }}  as first_departure_s,
        last_stop_id,
        last_arrival,
        {{ gtfs_time_to_seconds('last_arrival') }}     as last_arrival_s,
        n_stops::int                                    as n_stops,
        _feed_date                                      as feed_date
    from source
)

select * from renamed
