-- Business-level health signals per day, next to the technical checks.

with events as (

    select
        event_date,
        count(*) as events,
        count(*) filter (where was_redelivered) as redelivered_events,
        count(*) filter (where arrival_lag_days > 0) as late_events,
        count(*) filter (where merchant_version_id is null) as events_without_pricing,
        count(*) filter (where usd_per_unit is null) as events_without_fx
    from {{ ref('fct_payment_events') }}
    group by event_date

),

recon as (

    select
        coalesce(settlement_date, event_date) as event_date,
        count(*) filter (where is_break) as settlement_breaks,
        count(*) filter (where recon_status not in ('pending_settlement', 'awaiting_event')) as settlement_items
    from {{ ref('fct_settlement_recon') }}
    group by coalesce(settlement_date, event_date)

),

gl as (

    select
        business_date as event_date,
        count(*) filter (where tieout_status not in ('tied', 'not_yet_posted', 'provisional')) as gl_breaks
    from {{ ref('rpt_gl_tieout_daily') }}
    group by business_date

)

select
    e.event_date,
    e.events,
    e.redelivered_events,
    round(100.0 * e.redelivered_events / nullif(e.events, 0), 3) as redelivery_rate_pct,
    e.late_events,
    round(100.0 * e.late_events / nullif(e.events, 0), 3) as late_arrival_rate_pct,
    e.events_without_pricing,
    e.events_without_fx,
    coalesce(r.settlement_breaks, 0) as settlement_breaks,
    round(100.0 * coalesce(r.settlement_breaks, 0) / nullif(r.settlement_items, 0), 3) as settlement_break_rate_pct,
    coalesce(g.gl_breaks, 0) as gl_breaks
from events as e
left join recon as r on e.event_date = r.event_date
left join gl as g on e.event_date = g.event_date
