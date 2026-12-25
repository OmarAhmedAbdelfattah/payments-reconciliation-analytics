with events as (

    select * from {{ ref('fct_payment_events') }}

),

payments as (

    select
        payment_id,
        min(merchant_id) as merchant_id,
        min(currency) as currency,
        min(payment_method) as payment_method,
        min(card_scheme) as card_scheme,
        min(customer_id) as customer_id,
        min(event_at) filter (where event_type in ('authorized', 'authorization_failed')) as created_at,
        max(amount_minor) filter (where event_type in ('authorized', 'authorization_failed')) as requested_amount_minor,
        bool_or(event_type = 'authorized') as is_authorized,
        min(event_at) filter (where event_type = 'captured') as captured_at,
        coalesce(sum(amount_minor) filter (where event_type = 'captured'), 0) as captured_minor,
        min(event_at) filter (where event_type = 'refunded') as refunded_at,
        coalesce(sum(amount_minor) filter (where event_type = 'refunded'), 0) as refunded_minor,
        min(event_at) filter (where event_type = 'chargeback') as chargeback_at,
        coalesce(sum(amount_minor) filter (where event_type = 'chargeback'), 0) as chargeback_minor,
        bool_or(event_type = 'voided') as is_voided,
        sum(mdr_revenue_minor) as mdr_revenue_minor,
        sum(expected_acquirer_fee_minor) as acquirer_cost_minor,
        max(usd_per_unit) filter (where event_type = 'captured') as capture_usd_per_unit
    from events
    group by payment_id

)

select
    payment_id,
    merchant_id,
    customer_id,
    currency,
    payment_method,
    card_scheme,
    created_at,
    created_at::date as created_date,
    requested_amount_minor,
    case
        when chargeback_minor > 0 then 'charged_back'
        when refunded_minor > 0 and refunded_minor >= captured_minor then 'refunded'
        when refunded_minor > 0 then 'partially_refunded'
        when captured_minor > 0 then 'captured'
        when is_voided then 'voided'
        when is_authorized then 'authorized'
        when created_at is null then 'unknown'
        else 'declined'
    end as payment_status,
    is_authorized,
    captured_at,
    captured_minor,
    refunded_at,
    refunded_minor,
    chargeback_at,
    chargeback_minor,
    captured_minor - refunded_minor - chargeback_minor as net_sales_minor,
    mdr_revenue_minor,
    acquirer_cost_minor,
    mdr_revenue_minor - acquirer_cost_minor as contribution_minor,
    extract(epoch from captured_at - created_at) as seconds_to_capture,
    round(captured_minor / 100.0 * capture_usd_per_unit, 2) as captured_usd
from payments
