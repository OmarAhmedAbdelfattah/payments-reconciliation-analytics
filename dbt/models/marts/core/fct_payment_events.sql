{{
    config(
        materialized='incremental',
        unique_key='event_id',
        incremental_strategy='delete+insert',
        indexes=[
            {'columns': ['event_id'], 'unique': True},
            {'columns': ['payment_id']},
            {'columns': ['event_date']},
        ]
    )
}}

with events as (

    select * from {{ ref('stg_payments__events') }}
    {% if is_incremental() %}
        -- watermark on the latest delivery: picks up new and late events, and re-processes
        -- events the gateway re-sent so was_redelivered stays correct
        where last_delivered_at > (select coalesce(max(last_delivered_at), '1900-01-01') from {{ this }})
    {% endif %}

),

pricing as (

    select * from {{ ref('int_merchants__pricing_history') }}

),

contract as (

    select * from {{ ref('acquirer_fee_contract') }}

),

chargeback_fees as (

    select * from {{ ref('acquirer_chargeback_fees') }}

),

fx as (

    select * from {{ ref('int_fx__daily_rates') }}

),

joined as (

    select
        e.*,
        case e.event_type
            when 'captured' then 'capture'
            when 'refunded' then 'refund'
            when 'chargeback' then 'chargeback'
        end as settlement_record_type,
        p.merchant_version_id,
        p.pricing_tier,
        p.mdr_bps,
        p.fixed_fee_minor as mdr_fixed_fee_minor,
        c.cost_bps as acquirer_cost_bps,
        c.fixed_fee_minor as acquirer_fixed_fee_minor,
        cb.chargeback_fee_minor,
        fx.usd_per_unit
    from events as e
    left join pricing as p
        on
            e.merchant_id = p.merchant_id
            and e.event_date >= p.valid_from
            and (e.event_date < p.valid_to or p.valid_to is null)
    left join contract as c
        on e.card_scheme = c.card_scheme
    left join chargeback_fees as cb
        on e.currency = cb.currency
    left join fx
        on
            e.currency = fx.currency
            and e.event_date = fx.rate_date

),

economics as (

    select
        *,
        case
            when event_type = 'captured'
                then round(amount_minor * mdr_bps / 10000.0) + mdr_fixed_fee_minor
            else 0
        end as mdr_revenue_minor,
        case
            when event_type = 'captured' then round(amount_minor * acquirer_cost_bps / 10000.0) + acquirer_fixed_fee_minor
            when event_type = 'chargeback' then chargeback_fee_minor
            else 0
        end as expected_acquirer_fee_minor,
        case
            when event_type = 'captured' then amount_minor
            when event_type in ('refunded', 'chargeback') then -amount_minor
            else 0
        end as expected_gross_minor
    from joined

)

select
    event_id,
    payment_id,
    merchant_id,
    merchant_version_id,
    event_type,
    event_at,
    event_date,
    currency,
    amount_minor,
    payment_method,
    card_scheme,
    device_type,
    customer_id,
    settlement_record_type,
    settlement_record_type is not null as is_settleable,
    pricing_tier,
    mdr_bps,
    mdr_revenue_minor::bigint as mdr_revenue_minor,
    expected_acquirer_fee_minor::bigint as expected_acquirer_fee_minor,
    expected_gross_minor::bigint as expected_gross_minor,
    (expected_gross_minor - expected_acquirer_fee_minor)::bigint as expected_net_minor,
    usd_per_unit,
    round(amount_minor / 100.0 * usd_per_unit, 2) as amount_usd,
    round(mdr_revenue_minor / 100.0 * usd_per_unit, 4) as mdr_revenue_usd,
    round(expected_acquirer_fee_minor / 100.0 * usd_per_unit, 4) as expected_acquirer_fee_usd,
    was_redelivered,
    arrival_lag_days,
    file_date,
    loaded_at,
    last_delivered_at
from economics
