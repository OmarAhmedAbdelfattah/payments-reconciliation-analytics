select *
from {{ ref('stg_acquirer__settlement_lines') }}
where net_minor <> gross_minor - fee_minor
