with source as (

    select * from {{ source('raw', 'acquirer_settlement_lines') }}

)

select
    settlement_line_id,
    batch_id,
    settlement_date::date as settlement_date,
    transaction_date::date as transaction_date,
    merchant_reference as payment_id,
    acquirer_reference,
    lower(record_type) as record_type,
    lower(card_scheme) as card_scheme,
    upper(currency) as currency,
    {{ to_minor_units('gross_amount') }} as gross_minor,
    {{ to_minor_units('fee_amount') }} as fee_minor,
    {{ to_minor_units('net_amount') }} as net_minor,
    _source_file as source_file,
    _loaded_at::timestamptz as loaded_at
from source
