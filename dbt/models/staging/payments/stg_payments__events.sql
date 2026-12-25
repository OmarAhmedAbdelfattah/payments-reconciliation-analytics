with source as (

    select * from {{ source('raw', 'payment_events') }}

),

parsed as (

    select
        event_id,
        payload ->> 'type' as webhook_type,
        case payload ->> 'type'
            when 'payment.authorized' then 'authorized'
            when 'payment.authorization_failed' then 'authorization_failed'
            when 'payment.captured' then 'captured'
            when 'payment.voided' then 'voided'
            when 'refund.succeeded' then 'refunded'
            when 'dispute.created' then 'chargeback'
        end as event_type,
        (payload ->> 'created_at')::timestamptz as event_at,
        ((payload ->> 'created_at')::timestamptz at time zone 'UTC')::date as event_date,
        payload ->> 'api_version' as api_version,
        payload -> 'data' ->> 'payment_id' as payment_id,
        payload -> 'data' ->> 'merchant_id' as merchant_id,
        (payload -> 'data' -> 'amount' ->> 'value')::bigint as amount_minor,
        upper(payload -> 'data' -> 'amount' ->> 'currency') as currency,
        payload -> 'data' -> 'payment_method' ->> 'type' as payment_method,
        lower(payload -> 'data' -> 'payment_method' ->> 'card_scheme') as card_scheme,
        payload -> 'data' -> 'customer' ->> 'id' as customer_id,
        payload -> 'data' -> 'device' ->> 'type' as device_type,
        _source_file as source_file,
        _file_date::date as file_date,
        _loaded_at::timestamptz as loaded_at
    from source

),

deduplicated as (

    -- the gateway re-sends some events; keep the first delivery
    select
        *,
        row_number() over (partition by event_id order by file_date, loaded_at, source_file) as delivery_rank,
        count(*) over (partition by event_id) as delivery_count,
        max(loaded_at) over (partition by event_id) as last_delivered_at
    from parsed

)

select
    event_id,
    webhook_type,
    event_type,
    event_at,
    event_date,
    api_version,
    payment_id,
    merchant_id,
    amount_minor,
    currency,
    payment_method,
    card_scheme,
    customer_id,
    device_type,
    source_file,
    file_date,
    loaded_at,
    last_delivered_at,
    delivery_count > 1 as was_redelivered,
    file_date - event_date as arrival_lag_days
from deduplicated
where delivery_rank = 1
