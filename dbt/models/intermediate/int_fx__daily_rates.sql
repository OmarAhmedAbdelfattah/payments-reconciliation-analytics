-- Rates are only published on business days; carry the last published rate forward.

with bounds as (

    select
        min(rate_date) as first_date,
        greatest(max(rate_date), (select max(event_date) from {{ ref('stg_payments__events') }})) as last_date
    from {{ ref('stg_fx__rates') }}

),

currencies as (

    select distinct currency from {{ ref('stg_fx__rates') }}

),

spine as (

    -- integer series keeps this independent of the session time zone
    select
        bounds.first_date + n as rate_date,
        c.currency
    from bounds
    cross join generate_series(0, bounds.last_date - bounds.first_date) as n
    cross join currencies as c

)

select
    s.rate_date,
    s.currency,
    r.usd_per_unit,
    r.rate_date as published_rate_date,
    r.rate_date <> s.rate_date as is_carried_forward
from spine as s
left join lateral (  -- noqa: ST05
    select
        f.rate_date,
        f.usd_per_unit
    from {{ ref('stg_fx__rates') }} as f
    where
        f.currency = s.currency
        and f.rate_date <= s.rate_date
    order by f.rate_date desc
    limit 1
) as r on true
