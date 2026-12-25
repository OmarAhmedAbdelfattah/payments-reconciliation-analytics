-- Month-end view: GL by accounting period vs sub-ledger by business month.
-- Entries posted to the wrong period tie out daily but break here.

with subledger as (

    select
        to_char(business_date, 'YYYY-MM') as accounting_period,
        currency,
        account_code,
        sum(subledger_minor) as subledger_minor
    from {{ ref('rpt_gl_tieout_daily') }}
    group by 1, 2, 3

),

gl as (

    select
        g.accounting_period,
        g.currency,
        g.account_code,
        sum(case
            when a.account_type = 'revenue' then g.credit_minor - g.debit_minor
            else g.debit_minor - g.credit_minor
        end) as gl_minor,
        sum(case
            when g.accounting_period <> to_char(g.business_date, 'YYYY-MM')
                then case
                    when a.account_type = 'revenue' then g.credit_minor - g.debit_minor
                    else g.debit_minor - g.credit_minor
                end
            else 0
        end) as posted_from_other_period_minor
    from {{ ref('stg_finance__gl_journal_lines') }} as g
    inner join {{ ref('chart_of_accounts') }} as a on g.account_code = a.account_code
    where a.pnl_line is not null
    group by 1, 2, 3

),

last_posting as (

    select max(posting_date) as last_posting_date from {{ ref('stg_finance__gl_journal_lines') }}

)

select
    coalesce(s.accounting_period, g.accounting_period) as accounting_period,
    coalesce(s.currency, g.currency) as currency,
    coalesce(s.account_code, g.account_code) as account_code,
    coalesce(s.subledger_minor, 0) as subledger_minor,
    coalesce(g.gl_minor, 0) as gl_minor,
    coalesce(g.gl_minor, 0) - coalesce(s.subledger_minor, 0) as difference_minor,
    coalesce(g.posted_from_other_period_minor, 0) as posted_from_other_period_minor,
    abs(coalesce(g.gl_minor, 0) - coalesce(s.subledger_minor, 0)) <= {{ var('amount_tolerance_minor') }} as is_tied,
    -- a period is closed once its last business day has been posted
    (to_date(coalesce(s.accounting_period, g.accounting_period), 'YYYY-MM') + interval '1 month')::date
    <= lp.last_posting_date as is_period_closed
from subledger as s
full outer join gl as g
    on
        s.accounting_period = g.accounting_period
        and s.currency = g.currency
        and s.account_code = g.account_code
cross join last_posting as lp
