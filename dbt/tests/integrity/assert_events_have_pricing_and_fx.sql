{{ config(severity='warn') }}

-- an event without a pricing version or fx rate means revenue is understated
select
    event_id,
    merchant_id,
    event_date,
    merchant_version_id,
    usd_per_unit
from {{ ref('fct_payment_events') }}
where
    merchant_version_id is null
    or usd_per_unit is null
