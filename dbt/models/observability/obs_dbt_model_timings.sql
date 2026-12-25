-- Latest build time per model and how it compares with its recent history.

with builds as (

    select
        node_name,
        schema_name,
        resource_type,
        status,
        execution_seconds,
        rows_affected,
        completed_at,
        row_number() over (partition by node_unique_id order by completed_at desc) as recency
    from {{ ref('stg_ops__dbt_node_results') }}
    where resource_type in ('model', 'seed', 'snapshot')

)

select
    node_name,
    schema_name,
    resource_type,
    max(completed_at) filter (where recency = 1) as last_built_at,
    max(status) filter (where recency = 1) as last_status,
    max(execution_seconds) filter (where recency = 1) as last_execution_seconds,
    round(avg(execution_seconds) filter (where recency between 2 and 11), 2) as avg_execution_seconds_prev_10,
    max(rows_affected) filter (where recency = 1) as last_rows_affected,
    count(*) filter (where status = 'error') as error_count_all_time
from builds
group by 1, 2, 3
