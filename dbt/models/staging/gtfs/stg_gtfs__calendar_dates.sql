
with source as (
    select * from {{ source('raw_gtfs', 'calendar_dates') }}
),

renamed as (
    select
        service_id,
        to_date(date, 'YYYYMMDD')  as service_date,
        exception_type::int        as exception_type,
        _feed_date                 as feed_date
    from source
)

select * from renamed
