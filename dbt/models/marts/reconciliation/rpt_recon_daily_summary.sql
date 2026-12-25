-- Daily view the finance ops team works from: how much matched and what is still open.

with lines as (

    select
        coalesce(settlement_date, event_date) as recon_date,
        currency,
        recon_status,
        is_break,
        coalesce(settled_net_minor, expected_net_minor) as net_minor,
        abs(coalesce(gross_variance_minor, 0)) + abs(coalesce(fee_variance_minor, 0)) as abs_variance_minor
    from {{ ref('fct_settlement_recon') }}

)

select
    recon_date,
    currency,
    count(*) as total_items,
    count(*) filter (where recon_status = 'matched') as matched_items,
    count(*) filter (where recon_status in ('pending_settlement', 'awaiting_event')) as pending_items,
    count(*) filter (where is_break) as break_items,
    count(*) filter (where recon_status = 'missing_in_settlement') as missing_in_settlement,
    count(*) filter (where recon_status = 'unexpected_in_settlement') as unexpected_in_settlement,
    count(*) filter (where recon_status = 'duplicate_in_settlement') as duplicate_in_settlement,
    count(*) filter (where recon_status = 'amount_mismatch') as amount_mismatch,
    count(*) filter (where recon_status = 'fee_mismatch') as fee_mismatch,
    sum(net_minor) as net_minor,
    sum(net_minor) filter (where is_break) as break_net_minor,
    sum(abs_variance_minor) as abs_variance_minor,
    round(
        100.0 * count(*) filter (where recon_status = 'matched')
        / nullif(count(*) filter (where recon_status not in ('pending_settlement', 'awaiting_event')), 0), 3
    ) as match_rate_pct
from lines
group by recon_date, currency
