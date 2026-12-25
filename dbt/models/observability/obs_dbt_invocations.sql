with nodes as (

    select * from {{ ref('stg_ops__dbt_node_results') }}

)

select
    invocation_id,
    pipeline_run_id,
    dbt_command,
    target_name,
    invocation_started_at as started_at,
    invocation_finished_at as finished_at,
    round(extract(epoch from invocation_finished_at - invocation_started_at)) as duration_seconds,
    count(*) filter (where resource_type in ('model', 'seed', 'snapshot')) as nodes_built,
    count(*) filter (where resource_type in ('model', 'seed', 'snapshot') and status = 'error') as nodes_errored,
    count(*) filter (where resource_type in ('model', 'seed', 'snapshot') and status = 'skipped') as nodes_skipped,
    count(*) filter (where resource_type = 'test') as tests_run,
    count(*) filter (where resource_type = 'test' and status = 'pass') as tests_passed,
    count(*) filter (where resource_type = 'test' and status = 'warn') as tests_warned,
    count(*) filter (where resource_type = 'test' and status in ('fail', 'error')) as tests_failed,
    sum(rows_affected) filter (where resource_type = 'model') as rows_affected,
    case
        when count(*) filter (where status in ('error', 'fail')) > 0 then 'failed'
        when count(*) filter (where status in ('warn', 'skipped')) > 0 then 'warning'
        else 'success'
    end as run_status
from nodes
group by 1, 2, 3, 4, 5, 6
