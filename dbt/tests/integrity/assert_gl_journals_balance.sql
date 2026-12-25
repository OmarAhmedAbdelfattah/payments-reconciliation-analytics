select
    journal_id,
    sum(debit_minor) as debits,
    sum(credit_minor) as credits
from {{ ref('stg_finance__gl_journal_lines') }}
group by journal_id
having sum(debit_minor) <> sum(credit_minor)
