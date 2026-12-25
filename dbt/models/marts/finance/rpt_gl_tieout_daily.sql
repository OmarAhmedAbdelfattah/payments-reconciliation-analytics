-- Payments sub-ledger (what the platform says) vs general ledger (what finance posted), by business date.

with expected as (

    select
        event_date as business_date,
        currency,
        '4000' as account_code,
        sum(mdr_revenue_minor) as amount_minor
    from {{ ref('fct_payment_events') }}
    where event_type = 'captured'
    group by 1, 2
    union all
    select
        event_date as business_date,
        currency,
        '5000' as account_code,
        sum(expected_acquirer_fee_minor) as amount_minor
    from {{ ref('fct_payment_events') }}
    where event_type = 'captured'
    group by 1, 2
    union all
    select
        event_date as business_date,
        currency,
        '5100' as account_code,
        sum(expected_acquirer_fee_minor) as amount_minor
    from {{ ref('fct_payment_events') }}
    where event_type = 'chargeback'
    group by 1, 2

),

posted as (

    select
        g.business_date,
        g.currency,
        g.account_code,
        sum(case
            when a.account_type = 'revenue' then g.credit_minor - g.debit_minor
            else g.debit_minor - g.credit_minor
        end) as amount_minor,
        count(distinct g.journal_id) as journal_count,
        max(g.posting_date) as last_posting_date
    from {{ ref('stg_finance__gl_journal_lines') }} as g
    inner join {{ ref('chart_of_accounts') }} as a on g.account_code = a.account_code
    where a.pnl_line is not null
    group by 1, 2, 3

),

as_of as (

    select max(posting_date) as last_posting_date from {{ ref('stg_finance__gl_journal_lines') }}

)

select
    coalesce(e.business_date, p.business_date) as business_date,
    coalesce(e.currency, p.currency) as currency,
    coalesce(e.account_code, p.account_code) as account_code,
    c.pnl_line,
    coalesce(e.amount_minor, 0) as subledger_minor,
    coalesce(p.amount_minor, 0) as gl_minor,
    coalesce(p.amount_minor, 0) - coalesce(e.amount_minor, 0) as difference_minor,
    coalesce(p.journal_count, 0) as journal_count,
    case
        when abs(coalesce(p.amount_minor, 0) - coalesce(e.amount_minor, 0)) <= {{ var('amount_tolerance_minor') }} then 'tied'
        when p.amount_minor is null and coalesce(e.business_date, p.business_date) >= a.last_posting_date then 'not_yet_posted'
        when p.amount_minor is null then 'missing_in_gl'
        -- recent days can still receive late gateway events, so a gap there is not final yet
        when
            coalesce(e.business_date, p.business_date) >= a.last_posting_date - {{ var('late_arrival_window_days') }}
            and p.journal_count = 1 then 'provisional'
        when p.journal_count > 1 then 'duplicate_posting'
        when p.amount_minor > e.amount_minor then 'over_posted'
        else 'under_posted'
    end as tieout_status
from expected as e
full outer join posted as p
    on
        e.business_date = p.business_date
        and e.currency = p.currency
        and e.account_code = p.account_code
left join {{ ref('chart_of_accounts') }} as c
    on coalesce(e.account_code, p.account_code) = c.account_code
cross join as_of as a
