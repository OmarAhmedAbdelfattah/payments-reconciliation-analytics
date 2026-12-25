select
    recon_id,
    recon_status,
    recon_status not in ('matched', 'pending_deposit') as is_break,
    batch_id,
    currency,
    settlement_date,
    line_count,
    batch_net_minor,
    statement_line_id,
    value_date,
    bank_amount_minor,
    variance_minor,
    days_to_bank,
    match_method,
    as_of_date
from {{ ref('int_recon__batch_bank_matching') }}
