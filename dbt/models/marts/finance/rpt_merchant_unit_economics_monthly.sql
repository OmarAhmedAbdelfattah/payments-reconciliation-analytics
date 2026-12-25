with daily as (

    select * from {{ ref('fct_merchant_daily_revenue') }}

),

merchants as (

    select * from {{ ref('dim_merchants') }}

),

monthly as (

    select
        merchant_id,
        date_trunc('month', revenue_date)::date as revenue_month,
        currency,
        sum(attempted_payments) as attempted_payments,
        sum(declined_payments) as declined_payments,
        sum(captured_payments) as captured_payments,
        sum(tpv_minor) as tpv_minor,
        sum(refunds_minor) as refunds_minor,
        sum(chargebacks_minor) as chargebacks_minor,
        sum(chargeback_count) as chargeback_count,
        sum(mdr_revenue_minor) as mdr_revenue_minor,
        sum(processing_cost_minor) as processing_cost_minor,
        sum(chargeback_fees_minor) as chargeback_fees_minor,
        sum(net_revenue_minor) as net_revenue_minor,
        sum(tpv_usd) as tpv_usd,
        sum(mdr_revenue_usd) as mdr_revenue_usd,
        sum(net_revenue_usd) as net_revenue_usd
    from daily
    group by 1, 2, 3

)

select
    m.*,
    d.category,
    d.country,
    d.pricing_tier,
    d.risk_level,
    round(10000.0 * m.mdr_revenue_minor / nullif(m.tpv_minor, 0), 1) as take_rate_bps,
    round(10000.0 * m.net_revenue_minor / nullif(m.tpv_minor, 0), 1) as net_take_rate_bps,
    round(100.0 * m.net_revenue_minor / nullif(m.mdr_revenue_minor, 0), 1) as gross_margin_pct,
    round(100.0 * m.declined_payments / nullif(m.attempted_payments, 0), 2) as decline_rate_pct,
    round(100.0 * m.refunds_minor / nullif(m.tpv_minor, 0), 2) as refund_rate_pct,
    round(10000.0 * m.chargeback_count / nullif(m.captured_payments, 0), 1) as chargeback_rate_bps,
    round(m.tpv_minor / 100.0 / nullif(m.captured_payments, 0), 2) as avg_ticket
from monthly as m
left join merchants as d on m.merchant_id = d.merchant_id
