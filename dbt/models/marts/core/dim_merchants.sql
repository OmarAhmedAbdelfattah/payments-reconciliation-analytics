with latest_extract as (

    select distinct on (merchant_id) *
    from {{ ref('stg_backoffice__merchants') }}
    order by merchant_id asc, updated_at desc

),

pricing_changes as (

    select
        merchant_id,
        count(*) - 1 as pricing_versions_changed,
        min(mdr_bps) filter (where version_number = 1) as initial_mdr_bps
    from {{ ref('int_merchants__pricing_history') }}
    group by merchant_id

),

activity as (

    select
        merchant_id,
        min(created_date) as first_payment_date,
        max(created_date) as last_payment_date
    from {{ ref('fct_payments') }}
    group by merchant_id

)

select
    m.merchant_id,
    m.legal_name,
    m.category,
    m.country,
    m.currency,
    m.pricing_tier,
    m.mdr_bps as current_mdr_bps,
    p.initial_mdr_bps,
    m.fixed_fee_minor as current_fixed_fee_minor,
    m.risk_level,
    m.status,
    m.onboarded_at,
    date_trunc('month', m.onboarded_at)::date as onboarding_cohort,
    a.first_payment_date,
    a.last_payment_date,
    p.pricing_versions_changed
from latest_extract as m
left join pricing_changes as p on m.merchant_id = p.merchant_id
left join activity as a on m.merchant_id = a.merchant_id
