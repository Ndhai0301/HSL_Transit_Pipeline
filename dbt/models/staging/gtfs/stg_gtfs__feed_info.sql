
with source as (
    select * from {{ source('raw_gtfs', 'feed_info') }}
),

renamed as (
    select
        nullif(trim(feed_publisher_name), '')  as feed_publisher_name,
        nullif(trim(feed_publisher_url), '')   as feed_publisher_url,
        nullif(trim(feed_lang), '')            as feed_lang,
        to_date(feed_start_date, 'YYYYMMDD')   as feed_start_date,
        to_date(feed_end_date, 'YYYYMMDD')     as feed_end_date,
        nullif(trim(feed_version), '')         as feed_version,
        _feed_date                             as feed_date
    from source
)

select * from renamed
