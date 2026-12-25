{% macro create_audit_tables() %}
    create schema if not exists audit;

    create table if not exists audit.dbt_invocations (
        invocation_id     text primary key,
        pipeline_run_id   text,
        dbt_command       text,
        target_name       text,
        selector          text,
        started_at        timestamptz,
        finished_at       timestamptz
    );

    create table if not exists audit.dbt_node_results (
        invocation_id      text,
        node_unique_id     text,
        resource_type      text,
        node_name          text,
        schema_name        text,
        status             text,
        execution_seconds  numeric,
        rows_affected      bigint,
        failures           bigint,
        message            text,
        completed_at       timestamptz
    );
{% endmacro %}


{% macro log_run_results(results) %}
    {% if execute and flags.WHICH in ['run', 'build', 'test', 'seed', 'snapshot'] %}
        {% set selector = (invocation_args_dict.get('select') or []) | join(' ') %}
        {% set sql %}
            insert into audit.dbt_invocations values (
                '{{ invocation_id }}',
                '{{ var("pipeline_run_id") }}',
                '{{ flags.WHICH }}',
                '{{ target.name }}',
                '{{ selector | replace("'", "''") }}',
                '{{ run_started_at }}',
                now()
            ) on conflict (invocation_id) do nothing;

            {% for r in results %}
                {% set rows = r.adapter_response.get('rows_affected') if r.adapter_response else none %}
                insert into audit.dbt_node_results values (
                    '{{ invocation_id }}',
                    '{{ r.node.unique_id }}',
                    '{{ r.node.resource_type }}',
                    '{{ r.node.name }}',
                    '{{ r.node.schema }}',
                    '{{ r.status }}',
                    {{ r.execution_time | round(3) }},
                    {{ rows if rows is not none else 'null' }},
                    {{ r.failures if r.failures is not none else 'null' }},
                    {% if r.message %}'{{ (r.message | string)[:500] | replace("'", "''") }}'{% else %}null{% endif %},
                    now()
                );
            {% endfor %}
        {% endset %}
        {% do run_query(sql) %}
    {% endif %}
{% endmacro %}
