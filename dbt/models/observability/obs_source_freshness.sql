-- Load freshness per source, measured on when files actually arrived, against the SLA seed.

with loads as (

    select * from {{ ref('stg_ops__ingestion_log') }}

),

latest_attempt as (

    -- a failed file that later loaded successfully is resolved
    select distinct on (source_name, file_name)
        source_name,
        file_name,
        status
    from loads
    order by source_name asc, file_name asc, started_at desc

),

unresolved as (

    select
        source_name,
        count(*) as unresolved_failed_files
    from latest_attempt
    where status = 'failed'
    group by source_name

),

latest as (

    select
        source_name,
        max(finished_at) filter (where status = 'success') as last_successful_load_at,
        max(file_date) filter (where status = 'success') as latest_file_date,
        max(finished_at) filter (where status = 'failed') as last_failed_load_at,
        count(*) filter (where status = 'success' and finished_at > now() - interval '24 hours') as files_loaded_24h,
        count(*) filter (where status = 'failed' and finished_at > now() - interval '24 hours') as failed_loads_24h
    from loads
    group by source_name

),

newest_data as (

    select max(latest_file_date) as platform_latest_file_date from latest

)

select
    s.source_name,
    s.raw_table,
    s.owner,
    s.expected_frequency,
    s.warn_after_hours,
    s.error_after_hours,
    l.last_successful_load_at,
    l.latest_file_date,
    n.platform_latest_file_date - l.latest_file_date as days_behind_other_sources,
    round(extract(epoch from now() - l.last_successful_load_at) / 3600.0, 1) as hours_since_last_load,
    l.files_loaded_24h,
    l.failed_loads_24h,
    l.last_failed_load_at,
    coalesce(u.unresolved_failed_files, 0) as unresolved_failed_files,
    case
        when l.last_successful_load_at is null then 'error'
        when u.unresolved_failed_files > 0 then 'error'
        when now() - l.last_successful_load_at > s.error_after_hours * interval '1 hour' then 'error'
        when now() - l.last_successful_load_at > s.warn_after_hours * interval '1 hour' then 'warn'
        when s.expected_frequency = 'daily' and n.platform_latest_file_date - l.latest_file_date > 1 then 'warn'
        else 'ok'
    end as freshness_status
from {{ ref('source_freshness_slas') }} as s
left join latest as l on s.source_name = l.source_name
left join unresolved as u on s.source_name = u.source_name
cross join newest_data as n
