-- Fees charged above contract, grouped the way a claim is raised with the acquirer.

select
    date_trunc('week', settlement_date)::date as settlement_week,
    card_scheme,
    currency,
    count(*) as overcharged_lines,
    sum(expected_acquirer_fee_minor) as contracted_fee_minor,
    sum(settled_fee_minor) as charged_fee_minor,
    sum(fee_variance_minor) as overcharge_minor,
    sum(fee_variance_usd) as overcharge_usd,
    round(10000.0 * sum(settled_fee_minor) / nullif(sum(settled_gross_minor), 0), 1) as charged_bps,
    round(10000.0 * sum(expected_acquirer_fee_minor) / nullif(sum(settled_gross_minor), 0), 1) as contracted_bps
from {{ ref('fct_settlement_recon') }}
where
    recon_status = 'fee_mismatch'
    and fee_variance_minor > 0
group by 1, 2, 3
