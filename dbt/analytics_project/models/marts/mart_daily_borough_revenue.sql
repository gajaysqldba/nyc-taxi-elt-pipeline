{{
    config(
        materialized = 'table',
        partition_by = {
            "field": "pickup_date",
            "data_type": "date",
            "granularity": "day"
        },
        cluster_by = ["pickup_borough", "payment_type_name"]
    )
}}

with trips as (

    select *
    from {{ ref('fct_trips') }}

),

daily_borough_summary as (

    select
        pickup_date,
        coalesce(pickup_borough, 'Unknown')    as pickup_borough,
        coalesce(payment_type_name, 'Unknown') as payment_type_name,

        -- Volume
        count(*)                               as total_trips,
        countif(is_valid_trip_metric)          as valid_trips,
        sum(coalesce(passenger_count, 0))      as total_passengers,

        -- Revenue Totals (all preserved rows included for financial reconciliation)
        round(sum(fare_amount), 2)             as total_fare_amount,
        round(sum(tip_amount), 2)              as total_tip_amount,
        round(sum(tolls_amount), 2)            as total_tolls_amount,
        round(sum(total_amount), 2)            as total_revenue,

        -- Operational Averages (metric-specific guards so valid trips aren't dropped)
        round(avg(case when trip_distance > 0 then trip_distance end), 2)                 as avg_trip_distance,
        round(avg(case when trip_duration_minutes > 0 then trip_duration_minutes end), 2) as avg_trip_duration_minutes,

        -- Financial Ratios (NULL on invalid/negative rows from fct_trips)
        round(avg(fare_per_mile), 2)           as avg_fare_per_mile,
        round(avg(tip_percentage), 4)          as avg_tip_percentage

    from trips
    group by 1, 2, 3

)

select *
from daily_borough_summary