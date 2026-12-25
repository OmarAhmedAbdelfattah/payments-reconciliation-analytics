-- One row per merchant version captured by the incremental extracts.
-- The >= watermark re-reads the newest rows, so identical versions are collapsed here.

with source as (

    select * from {{ source('raw', 'backoffice_merchants') }}

),

typed as (

    select
        merchant_id,
        legal_name,
        lower(category) as category,
        upper(country) as country,
        upper(currency) as currency,
        lower(pricing_tier) as pricing_tier,
        mdr_bps::integer as mdr_bps,
        fixed_fee_minor::integer as fixed_fee_minor,
        lower(risk_level) as risk_level,
        lower(status) as status,
        onboarded_at::date as onboarded_at,
        created_at::timestamp as created_at,
        updated_at::timestamp as updated_at,
        _file_date::date as extract_date,
        _loaded_at::timestamptz as loaded_at
    from source

)

select *
from (
    select
        *,
        row_number() over (partition by merchant_id, updated_at order by loaded_at) as extract_rank
    from typed
) as ranked
where extract_rank = 1
