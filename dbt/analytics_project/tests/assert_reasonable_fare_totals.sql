{{ config(severity = 'warn') }}

select
    trip_sk,
    pickup_date,
    fare_amount,
    total_amount
from {{ ref('fct_trips') }}
where abs(total_amount) > 1000