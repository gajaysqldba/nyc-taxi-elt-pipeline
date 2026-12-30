{{ config(materialized='view') }}

with source as (

    select * from {{ source('raw_nyc_taxi', 'yellow_taxi_raw') }}

),

standardized as (

    select
        -- Identifiers & timestamps (strict snake_case)
        cast(VendorID as int64)                         as vendor_id,
        cast(tpep_pickup_datetime as timestamp)         as pickup_datetime,
        cast(tpep_dropoff_datetime as timestamp)        as dropoff_datetime,
        cast(RatecodeID as int64)                       as rate_code_id,
        cast(store_and_fwd_flag as string)              as store_and_fwd_flag,
        cast(PULocationID as int64)                     as pickup_location_id,
        cast(DOLocationID as int64)                     as dropoff_location_id,
        cast(payment_type as int64)                     as payment_type,

        -- Trip & passenger metrics
        cast(passenger_count as int64)                  as passenger_count,
        cast(trip_distance as float64)                  as trip_distance,

        -- Financial columns (coalesce additive drift columns to 0.0)
        cast(fare_amount as float64)                    as fare_amount,
        cast(extra as float64)                          as extra,
        cast(mta_tax as float64)                        as mta_tax,
        cast(tip_amount as float64)                     as tip_amount,
        cast(tolls_amount as float64)                   as tolls_amount,
        cast(improvement_surcharge as float64)          as improvement_surcharge,
        cast(congestion_surcharge as float64)           as congestion_surcharge,
        coalesce(cast(airport_fee as float64), 0.0)     as airport_fee,
        coalesce(cast(cbd_congestion_fee as float64), 0.0) as cbd_congestion_fee,
        cast(total_amount as float64)                   as total_amount,

        -- Lineage & derived partition metadata from _source_file (dt=YYYY-MM)
        safe.parse_date('%Y-%m', regexp_extract(_source_file, r'dt=(\d{4}-\d{2})')) as batch_month_date,
        cast(_ingested_at as timestamp)                 as _ingested_at,
        cast(_source_file as string)                    as _source_file

    from source

),

flagged as (

    select
        *,
        -- Quality & anomaly flags (Preserve & Flag philosophy)
        (
            pickup_datetime is null
            or (
                batch_month_date is not null
                and date_trunc(date(pickup_datetime), month) != batch_month_date
            )
        )                                               as is_out_of_month_pickup,
        (fare_amount < 0 or total_amount < 0)           as is_negative_fare,
        (trip_distance <= 0)                            as is_zero_or_neg_distance,
        (passenger_count is null or passenger_count = 0) as is_missing_passenger_count
    from standardized

),

with_keys as (

    select
        -- Canonical full-row surrogate key (INT64, deterministic across schema drift)
        farm_fingerprint(
            concat(
                coalesce(cast(vendor_id as string), ''), '|',
                coalesce(cast(pickup_datetime as string), ''), '|',
                coalesce(cast(dropoff_datetime as string), ''), '|',
                coalesce(cast(passenger_count as string), ''), '|',
                coalesce(format('%.2f', round(trip_distance, 2)), ''), '|',
                coalesce(cast(rate_code_id as string), ''), '|',
                coalesce(store_and_fwd_flag, ''), '|',
                coalesce(cast(pickup_location_id as string), ''), '|',
                coalesce(cast(dropoff_location_id as string), ''), '|',
                coalesce(cast(payment_type as string), ''), '|',
                coalesce(format('%.2f', round(fare_amount, 2)), ''), '|',
                coalesce(format('%.2f', round(extra, 2)), ''), '|',
                coalesce(format('%.2f', round(mta_tax, 2)), ''), '|',
                coalesce(format('%.2f', round(tip_amount, 2)), ''), '|',
                coalesce(format('%.2f', round(tolls_amount, 2)), ''), '|',
                coalesce(format('%.2f', round(improvement_surcharge, 2)), ''), '|',
                coalesce(format('%.2f', round(total_amount, 2)), ''), '|',
                coalesce(format('%.2f', round(congestion_surcharge, 2)), ''), '|',
                coalesce(format('%.2f', round(airport_fee, 2)), ''), '|',
                coalesce(format('%.2f', round(cbd_congestion_fee, 2)), '')
            )
        )                                               as trip_sk,

        *,

        -- Single Source of Truth composite analytics flag
        (
            not is_out_of_month_pickup
            and not is_negative_fare
            and not is_zero_or_neg_distance
        )         as is_valid_trip_metric

    from flagged

)

select *
from with_keys
where is_out_of_month_pickup = false
qualify row_number() over (
    partition by trip_sk
    order by _ingested_at desc, _source_file desc
) = 1