-- Fields that appeared after a source was first loaded (new CSV/Parquet columns, new JSON keys).

with registry as (

    select
        source as source_name,
        field_path,
        first_seen_file,
        first_seen_at,
        min(first_seen_at) over (partition by source) as source_first_load_at
    from {{ source('raw', 'schema_registry') }}

)

select
    source_name,
    field_path,
    first_seen_file,
    first_seen_at
from registry
where first_seen_at > source_first_load_at
