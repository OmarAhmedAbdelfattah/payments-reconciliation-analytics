select
    r.invocation_id,
    i.pipeline_run_id,
    i.dbt_command,
    i.target_name,
    i.started_at as invocation_started_at,
    i.finished_at as invocation_finished_at,
    r.node_unique_id,
    r.resource_type,
    r.node_name,
    r.schema_name,
    r.status,
    r.execution_seconds,
    r.rows_affected,
    r.failures,
    r.message,
    r.completed_at
from {{ source('audit', 'dbt_node_results') }} as r
left join {{ source('audit', 'dbt_invocations') }} as i
    on r.invocation_id = i.invocation_id
