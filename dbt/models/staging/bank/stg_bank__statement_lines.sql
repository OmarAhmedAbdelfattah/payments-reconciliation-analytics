with source as (

    select * from {{ source('raw', 'bank_statement_lines') }}

)

select
    statement_line_id,
    account_number,
    upper(currency) as currency,
    booking_date::date as booking_date,
    value_date::date as value_date,
    {{ to_minor_units('amount') }} as amount_minor,
    description,
    substring(description from 'ACQ-[A-Z]{3}-[0-9]{8}') as referenced_batch_id,
    case
        when description like 'ACQ SETTLEMENT%' then 'acquirer_settlement'
        when description like 'MERCHANT PAYOUT%' then 'merchant_payout'
        when description like 'BANK CHARGES%' then 'bank_charges'
        else 'other'
    end as line_category,
    _loaded_at::timestamptz as loaded_at
from source
