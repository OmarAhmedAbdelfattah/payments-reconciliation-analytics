-- Matches acquirer settlement batches to credits on the bank statement.
-- Pass 1 uses the batch id in the bank narrative. Pass 2 handles narratives that were
-- truncated by the bank: same currency, value date within 2 days, amount within 1%.

with batches as (

    select
        batch_id,
        currency,
        min(settlement_date) as settlement_date,
        count(*) as line_count,
        sum(net_minor) as batch_net_minor
    from {{ ref('stg_acquirer__settlement_lines') }}
    group by batch_id, currency

),

credits as (

    select *
    from {{ ref('stg_bank__statement_lines') }}
    where
        line_category = 'acquirer_settlement'
        and amount_minor > 0

),

by_reference as (

    select
        b.batch_id,
        c.statement_line_id,
        'batch_reference'::text as match_method
    from batches as b
    inner join credits as c on b.batch_id = c.referenced_batch_id

),

candidates as (

    select
        b.batch_id,
        c.statement_line_id,
        row_number() over (
            partition by b.batch_id
            order by abs(c.amount_minor - b.batch_net_minor), c.value_date - b.settlement_date
        ) as batch_rank,
        row_number() over (
            partition by c.statement_line_id
            order by abs(c.amount_minor - b.batch_net_minor), c.value_date - b.settlement_date
        ) as credit_rank
    from batches as b
    inner join credits as c
        on
            b.currency = c.currency
            and c.referenced_batch_id is null
            and c.value_date between b.settlement_date and b.settlement_date + 2
            and abs(c.amount_minor - b.batch_net_minor) <= abs(b.batch_net_minor) * 0.01
    where b.batch_id not in (select batch_id from by_reference)

),

by_amount as (

    select
        batch_id,
        statement_line_id,
        'amount_and_date'::text as match_method
    from candidates
    where batch_rank = 1 and credit_rank = 1

),

matches as (

    select * from by_reference
    union all
    select * from by_amount

),

as_of as (

    select max(value_date) as as_of_date from {{ ref('stg_bank__statement_lines') }}

),

batch_side as (

    select
        b.batch_id,
        b.currency,
        b.settlement_date,
        b.line_count,
        b.batch_net_minor,
        c.statement_line_id,
        c.value_date,
        c.amount_minor as bank_amount_minor,
        m.match_method
    from batches as b
    left join matches as m on b.batch_id = m.batch_id
    left join credits as c on m.statement_line_id = c.statement_line_id

),

unmatched_credits as (

    select
        null::text as batch_id,
        c.currency,
        null::date as settlement_date,
        null::bigint as line_count,
        null::bigint as batch_net_minor,
        c.statement_line_id,
        c.value_date,
        c.amount_minor as bank_amount_minor,
        null::text as match_method
    from credits as c
    where c.statement_line_id not in (select statement_line_id from matches)

)

select
    coalesce(s.batch_id, 'bank:' || s.statement_line_id) as recon_id,
    s.*,
    s.bank_amount_minor - s.batch_net_minor as variance_minor,
    s.value_date - s.settlement_date as days_to_bank,
    a.as_of_date,
    case
        when s.batch_id is null then 'unmatched_bank_credit'
        when s.statement_line_id is null and s.settlement_date + 2 < a.as_of_date then 'missing_deposit'
        when s.statement_line_id is null then 'pending_deposit'
        when s.bank_amount_minor < s.batch_net_minor - {{ var('amount_tolerance_minor') }} then 'short_deposit'
        when s.bank_amount_minor > s.batch_net_minor + {{ var('amount_tolerance_minor') }} then 'over_deposit'
        else 'matched'
    end as recon_status
from (
    select * from batch_side
    union all
    select * from unmatched_credits
) as s
cross join as_of as a
