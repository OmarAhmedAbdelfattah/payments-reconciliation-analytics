with events as (

    select * from {{ ref('fct_payment_events') }}

)

select
    merchant_id,
    event_date as revenue_date,
    currency,
    count(*) filter (where event_type in ('authorized', 'authorization_failed')) as attempted_payments,
    count(*) filter (where event_type = 'authorization_failed') as declined_payments,
    count(*) filter (where event_type = 'captured') as captured_payments,
    coalesce(sum(amount_minor) filter (where event_type = 'captured'), 0) as tpv_minor,
    coalesce(sum(amount_minor) filter (where event_type = 'refunded'), 0) as refunds_minor,
    coalesce(sum(amount_minor) filter (where event_type = 'chargeback'), 0) as chargebacks_minor,
    count(*) filter (where event_type = 'chargeback') as chargeback_count,
    sum(mdr_revenue_minor) as mdr_revenue_minor,
    coalesce(sum(expected_acquirer_fee_minor) filter (where event_type = 'captured'), 0) as processing_cost_minor,
    coalesce(sum(expected_acquirer_fee_minor) filter (where event_type = 'chargeback'), 0) as chargeback_fees_minor,
    sum(mdr_revenue_minor) - sum(expected_acquirer_fee_minor) as net_revenue_minor,
    max(usd_per_unit) as usd_per_unit,
    coalesce(sum(amount_usd) filter (where event_type = 'captured'), 0) as tpv_usd,
    sum(mdr_revenue_usd) as mdr_revenue_usd,
    sum(mdr_revenue_usd) - sum(expected_acquirer_fee_usd) as net_revenue_usd
from events
group by merchant_id, event_date, currency
