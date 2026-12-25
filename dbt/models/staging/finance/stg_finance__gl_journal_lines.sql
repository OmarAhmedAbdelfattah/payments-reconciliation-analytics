with source as (

    select * from {{ source('raw', 'gl_journal_lines') }}

)

select
    journal_id || '-' || line_no as journal_line_id,
    journal_id,
    line_no::integer as line_no,
    posting_date::date as posting_date,
    business_date::date as business_date,
    accounting_period,
    account_code,
    account_name,
    upper(currency) as currency,
    {{ to_minor_units('debit') }} as debit_minor,
    {{ to_minor_units('credit') }} as credit_minor,
    description,
    source_system,
    _loaded_at::timestamptz as loaded_at
from source
