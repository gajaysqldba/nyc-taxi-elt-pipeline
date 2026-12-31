{{ config(materialized='table') }}

select
    cast(vendor_id as int64)   as vendor_id,
    cast(vendor_name as string) as vendor_name
from {{ ref('vendors') }}