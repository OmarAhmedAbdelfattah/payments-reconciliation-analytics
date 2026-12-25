with source as (

    select * from {{ source('raw', 'fx_rates') }}

)

select
    rate_date::date as rate_date,
    upper(currency) as currency,
    usd_per_unit::numeric as usd_per_unit,
    source as rate_source
from source
