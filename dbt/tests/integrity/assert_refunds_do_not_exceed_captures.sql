select
    payment_id,
    captured_minor,
    refunded_minor,
    chargeback_minor
from {{ ref('fct_payments') }}
where refunded_minor + chargeback_minor > captured_minor
