select
    invocation_id,
    pipeline_run_id,
    node_name as test_name,
    case
        when node_name like 'assert_%' then 'business_rule'
        when node_name like 'unique_%' then 'uniqueness'
        when node_name like 'not_null_%' then 'completeness'
        when node_name like 'relationships_%' then 'referential_integrity'
        when node_name like 'accepted_values_%' then 'validity'
        when node_name like 'source_%' then 'source'
        else 'other'
    end as test_category,
    status,
    failures,
    message,
    execution_seconds,
    completed_at,
    row_number() over (partition by node_unique_id order by completed_at desc) = 1 as is_latest
from {{ ref('stg_ops__dbt_node_results') }}
where resource_type = 'test'
