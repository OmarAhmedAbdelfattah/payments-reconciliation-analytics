-- One row per health check. Feeds the status board on the Pipeline Health page.

with freshness as (

    select
        'freshness' as check_group,
        'source_freshness:' || source_name as check_name,
        source_name as subject,
        freshness_status as status,
        hours_since_last_load::text || ' h since last load' as detail,
        last_successful_load_at as observed_at
    from {{ ref('obs_source_freshness') }}

),

volume as (

    select
        'volume' as check_group,
        'ingestion_volume:' || source_name as check_name,
        source_name as subject,
        case volume_status
            when 'failed_load' then 'error'
            when 'low_volume' then 'warn'
            when 'high_volume' then 'warn'
            else 'ok'
        end as status,
        coalesce(rows_loaded, 0)::text || ' rows on ' || file_date::text
        || coalesce(' (x' || volume_ratio::text || ' vs 7-day avg)', '') as detail,
        loaded_at as observed_at
    from (
        select
            *,
            row_number() over (partition by source_name order by file_date desc) as rn
        from {{ ref('obs_ingestion_volume') }}
    ) as v
    where rn = 1

),

last_run as (

    select *
    from {{ ref('obs_dbt_invocations') }}
    where dbt_command = 'build'
    order by started_at desc
    limit 1

),

transformation as (

    select
        'transformation' as check_group,
        'dbt_last_run' as check_name,
        'dbt' as subject,
        case run_status when 'failed' then 'error' when 'warning' then 'warn' else 'ok' end as status,
        nodes_built::text || ' nodes, ' || tests_passed::text || '/' || tests_run::text
        || ' tests passed in ' || duration_seconds::text || ' s' as detail,
        finished_at as observed_at
    from last_run

),

reconciliation as (

    select
        'reconciliation' as check_group,
        'settlement_match_rate' as check_name,
        'acquirer' as subject,
        case
            when 100.0 * sum(matched_items) / nullif(sum(total_items - pending_items), 0) < 98 then 'error'
            when 100.0 * sum(matched_items) / nullif(sum(total_items - pending_items), 0) < 99.5 then 'warn'
            else 'ok'
        end as status,
        round(100.0 * sum(matched_items) / nullif(sum(total_items - pending_items), 0), 2)::text
        || '% matched, ' || sum(break_items)::text || ' open breaks' as detail,
        now() as observed_at
    from {{ ref('rpt_recon_daily_summary') }}

)

select * from freshness
union all
select * from volume
union all
select * from transformation
union all
select * from reconciliation
