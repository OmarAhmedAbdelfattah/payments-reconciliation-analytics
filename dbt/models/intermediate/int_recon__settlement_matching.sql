-- Matches every settleable payment event to the acquirer settlement report on (payment_id, record_type).

with expected as (

    select *
    from {{ ref('fct_payment_events') }}
    where is_settleable

),

lines as (

    select
        *,
        row_number() over (
            partition by payment_id, record_type
            order by settlement_date, settlement_line_id
        ) as line_rank
    from {{ ref('stg_acquirer__settlement_lines') }}

),

as_of as (

    select max(settlement_date) as as_of_date from lines

),

settled as (

    select
        l.settlement_line_id,
        l.batch_id,
        l.settlement_date,
        l.line_rank,
        l.gross_minor as settled_gross_minor,
        l.fee_minor as settled_fee_minor,
        l.net_minor as settled_net_minor,
        coalesce(e.payment_id, l.payment_id) as payment_id,
        coalesce(e.settlement_record_type, l.record_type) as record_type,
        coalesce(e.currency, l.currency) as currency,
        coalesce(e.card_scheme, l.card_scheme) as card_scheme,
        e.event_id,
        e.merchant_id,
        e.event_date,
        e.expected_gross_minor,
        e.expected_acquirer_fee_minor,
        e.expected_net_minor,
        e.usd_per_unit
    from lines as l
    left join expected as e
        on
            l.payment_id = e.payment_id
            and l.record_type = e.settlement_record_type

),

unsettled as (

    select
        null::text as settlement_line_id,
        null::text as batch_id,
        null::date as settlement_date,
        null::bigint as line_rank,
        null::bigint as settled_gross_minor,
        null::bigint as settled_fee_minor,
        null::bigint as settled_net_minor,
        e.payment_id,
        e.settlement_record_type as record_type,
        e.currency,
        e.card_scheme,
        e.event_id,
        e.merchant_id,
        e.event_date,
        e.expected_gross_minor,
        e.expected_acquirer_fee_minor,
        e.expected_net_minor,
        e.usd_per_unit
    from expected as e
    where not exists (
        select 1 from lines as l
        where l.payment_id = e.payment_id and l.record_type = e.settlement_record_type
    )

),

combined as (

    select * from settled
    union all
    select * from unsettled

)

select
    coalesce(c.settlement_line_id, 'unsettled:' || c.event_id) as recon_id,
    c.*,
    a.as_of_date,
    c.settlement_date - c.event_date as days_to_settle,
    c.settled_gross_minor - c.expected_gross_minor as gross_variance_minor,
    c.settled_fee_minor - c.expected_acquirer_fee_minor as fee_variance_minor,
    case
        -- the gateway can deliver an event a few days late, so give unknown lines time to match
        when
            c.settlement_line_id is not null and c.event_id is null
            and c.settlement_date + {{ var('late_arrival_window_days') }} >= a.as_of_date then 'awaiting_event'
        when c.settlement_line_id is not null and c.event_id is null then 'unexpected_in_settlement'
        when c.line_rank > 1 then 'duplicate_in_settlement'
        when
            c.settlement_line_id is null
            and c.event_date + {{ var('settlement_sla_days') }} < a.as_of_date then 'missing_in_settlement'
        when c.settlement_line_id is null then 'pending_settlement'
        when abs(c.settled_gross_minor - c.expected_gross_minor) > {{ var('amount_tolerance_minor') }} then 'amount_mismatch'
        when abs(c.settled_fee_minor - c.expected_acquirer_fee_minor) > {{ var('amount_tolerance_minor') }} then 'fee_mismatch'
        else 'matched'
    end as recon_status
from combined as c
cross join as_of as a
