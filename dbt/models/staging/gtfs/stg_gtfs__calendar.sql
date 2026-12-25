
with source as (
    select * from {{ source('raw_gtfs', 'calendar') }}
),

renamed as (
    select
        service_id,
        monday    = '1'                 as monday,
        tuesday   = '1'                 as tuesday,
        wednesday = '1'                 as wednesday,
        thursday  = '1'                 as thursday,
        friday    = '1'                 as friday,
        saturday  = '1'                 as saturday,
        sunday    = '1'                 as sunday,
        to_date(start_date, 'YYYYMMDD') as start_date,
        to_date(end_date, 'YYYYMMDD')   as end_date,
        _feed_date                      as feed_date
    from source
)

select * from renamed
