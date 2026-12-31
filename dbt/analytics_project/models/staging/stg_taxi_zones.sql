{{ config(materialized='view') }}

with source as (

    select * from {{ source('raw_nyc_taxi', 'taxi_zones_raw') }}

),

standardized as (

    select
        cast(LocationID as int64)    as location_id,
        cast(Borough as string)      as borough,
        cast(Zone as string)         as zone,
        cast(service_zone as string) as service_zone
    from source

)

select *
from standardized