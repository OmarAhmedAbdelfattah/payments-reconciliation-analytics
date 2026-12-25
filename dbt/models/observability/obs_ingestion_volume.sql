-- Rows received per source and file date, compared with the trailing 7-file average.

with daily as (

    select
        source_name,
        file_date,
        count(*) filter (where status = 'success') as files_loaded,
        count(*) filter (where status = 'failed') as files_failed,
        sum(rows_loaded) as rows_loaded,
        string_agg(distinct columns_added, ', ') as columns_added,
        max(finished_at) as loaded_at,
        sum(duration_seconds) as load_seconds
    from {{ ref('stg_ops__ingestion_log') }}
    group by source_name, file_date

),

with_baseline as (

    select
        *,
        avg(rows_loaded) over (
            partition by source_name order by file_date
            rows between 7 preceding and 1 preceding
        ) as trailing_avg_rows
    from daily

)

select
    source_name,
    file_date,
    files_loaded,
    files_failed,
    rows_loaded,
    round(trailing_avg_rows) as trailing_avg_rows,
    round(rows_loaded / nullif(trailing_avg_rows, 0), 2) as volume_ratio,
    case
        when files_failed > 0 then 'failed_load'
        when trailing_avg_rows is null then 'no_baseline'
        when rows_loaded < trailing_avg_rows * 0.5 then 'low_volume'
        when rows_loaded > trailing_avg_rows * 2 then 'high_volume'
        else 'normal'
    end as volume_status,
    columns_added,
    columns_added is not null as had_schema_change,
    loaded_at,
    load_seconds
from with_baseline
