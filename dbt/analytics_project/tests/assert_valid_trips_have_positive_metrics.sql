select
    trip_sk,
    pickup_date,
    fare_amount,
    trip_distance,
    total_amount
from {{ ref('fct_trips') }}
where is_valid_trip_metric = true
  and (
      fare_amount < 0
      or trip_distance <= 0
      or total_amount < 0
  )