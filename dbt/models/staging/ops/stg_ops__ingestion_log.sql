select
    load_id,
    run_id,
    source as source_name,
    source_format,
    target_table,
    file_name,
    file_date,
    checksum,
    rows_loaded,
    columns_added,
    status,
    error_message,
    started_at,
    finished_at,
    extract(epoch from finished_at - started_at) as duration_seconds
from {{ source('raw', 'ingestion_log') }}
