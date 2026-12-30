{{
    config(
        materialized = 'incremental',
        incremental_strategy = 'insert_overwrite',
        partition_by = {
            "field": "pickup_date",
            "data_type": "date",
            "granularity": "day"
        },
        cluster_by = ["pickup_location_id", "payment_type_id"],
        on_schema_change = 'append_new_columns'
    )
}}

with trips as (

    select *
    from {{ ref('stg_yellow_taxi') }}

    {% if is_incremental() %}
        {% if var('target_month', none) %}
            -- Targeted monthly run or historical backfill (e.g., passed from Airflow)
            where batch_month_date = date('{{ var("target_month") }}')
        {% else %}
            -- Default incremental run: re-process the latest loaded month
            where batch_month_date >= (
                select max(batch_month_date) from {{ this }}
            )
        {% endif %}
    {% endif %}

),

zones as (

    select * from {{ ref('dim_zones') }}

),

payment_types as (

    select * from {{ ref('dim_payment_types') }}

),

vendors as (

    select * from {{ ref('dim_vendors') }}

),

final as (

    select
        -- Keys
        t.trip_sk,
        t.vendor_id,
        t.pickup_location_id,
        t.dropoff_location_id,
        t.payment_type                                         as payment_type_id,

        -- Timestamps & Partition Key
        date(t.pickup_datetime)                                as pickup_date,
        t.pickup_datetime,
        t.dropoff_datetime,
        t.batch_month_date,

        -- Dimension Attributes (denormalized for fast BI queries)
        v.vendor_name,
        p.payment_type_name,
        pu.borough                                             as pickup_borough,
        pu.zone                                                as pickup_zone,
        do_z.borough                                           as dropoff_borough,
        do_z.zone                                              as dropoff_zone,

        -- Trip Metrics
        t.passenger_count,
        t.trip_distance,
        timestamp_diff(t.dropoff_datetime, t.pickup_datetime, minute) as trip_duration_minutes,

        -- Financials (preserved as-is per Preserve & Flag)
        t.fare_amount,
        t.extra,
        t.mta_tax,
        t.tip_amount,
        t.tolls_amount,
        t.improvement_surcharge,
        t.congestion_surcharge,
        t.airport_fee,
        t.total_amount,

        -- Derived Business Metrics (NULL on invalid/negative rows so averages aren't skewed)
        case
            when t.is_valid_trip_metric
            then safe_divide(t.fare_amount, t.trip_distance)
            else null
        end as fare_per_mile,

        case
            when t.is_valid_trip_metric
            then safe_divide(t.tip_amount, nullif(t.fare_amount, 0))
            else null
        end as tip_percentage,

        -- Data Quality Flags (carried forward from Silver)
        t.is_valid_trip_metric

    from trips t
    left join vendors v
        on t.vendor_id = v.vendor_id
    left join payment_types p
        on t.payment_type = p.payment_type_id
    left join zones pu
        on t.pickup_location_id = pu.location_id
    left join zones do_z
        on t.dropoff_location_id = do_z.location_id

)

select *
from final