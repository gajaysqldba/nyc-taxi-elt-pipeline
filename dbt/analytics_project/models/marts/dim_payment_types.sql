{{ config(materialized='table') }}

select
    cast(payment_type_id as int64)   as payment_type_id,
    cast(payment_type_name as string) as payment_type_name,
    cast(payment_description as string) as payment_description
from {{ ref('payment_types') }}