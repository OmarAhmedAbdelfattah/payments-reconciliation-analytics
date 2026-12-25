-- Type 2 history of merchant commercial terms, built from the back-office change extracts.
-- Built as a model rather than a dbt snapshot so it can be rebuilt from raw at any time.

with changes as (

    select
        *,
        md5(concat_ws('|', pricing_tier, mdr_bps, fixed_fee_minor, risk_level, status)) as attributes_hash
    from {{ ref('stg_backoffice__merchants') }}

),

flagged as (

    select
        *,
        lag(attributes_hash) over (partition by merchant_id order by updated_at) as previous_hash
    from changes

),

versions as (

    -- updates that touched other columns only are not new versions
    select *
    from flagged
    where previous_hash is null or previous_hash <> attributes_hash

)

select
    md5(merchant_id || '|' || updated_at::date) as merchant_version_id,
    merchant_id,
    row_number() over (partition by merchant_id order by updated_at) as version_number,
    pricing_tier,
    mdr_bps,
    fixed_fee_minor,
    risk_level,
    status,
    updated_at::date as valid_from,
    lead(updated_at::date) over (partition by merchant_id order by updated_at) as valid_to,
    lead(updated_at::date) over (partition by merchant_id order by updated_at) is null as is_current,
    extract_date as first_extracted_on
from versions
