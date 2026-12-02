{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='statement_id'
    )
}}

{% set lookback_days = 2 %}

with tagged_queries as (

    select *
    from {{ ref('int_query_history_tagged') }}
    where (
        coalesce(query_tags['dbt_invocation_id'], query_tags['@@dbt_invocation_id']) is not null
        or coalesce(query_tags['dbt_model'], query_tags['@@dbt_model_name'], query_tags['dbt_model_name']) is not null
        or coalesce(query_tags['dbt_materialized'], query_tags['@@dbt_materialized']) is not null
        or coalesce(query_tags['dbt_project'], query_tags['@@dbt_project']) is not null
    )
    {% if is_incremental() %}
      and coalesce(update_time, end_time, start_time) >= (
          select coalesce(
              date_sub(max(coalesce(update_time, end_time, start_time)), {{ lookback_days }}),
              timestamp('1970-01-01 00:00:00')
          )
          from {{ this }}
      )
    {% endif %}

),

dbt_queries as (

    select
        statement_id,
        query_date,
        date_trunc('hour', start_time) as query_hour,
        start_time,
        end_time,
        update_time,
        account_id,
        workspace_id,
        warehouse_id,
        executed_by,
        executed_by_user_id,
        executed_as,
        executed_as_user_id,
        coalesce(executed_as, executed_by) as effective_principal,
        execution_status,
        statement_type,
        from_result_cache,

        -- Extracted dbt query tags
        coalesce(query_tags['dbt_invocation_id'], query_tags['@@dbt_invocation_id']) as dbt_invocation_id,
        coalesce(query_tags['dbt_model'], query_tags['@@dbt_model_name'], query_tags['dbt_model_name']) as dbt_model,
        coalesce(query_tags['dbt_materialized'], query_tags['@@dbt_materialized']) as dbt_materialization,
        query_tags['dbt_project'] as dbt_project,
        query_tags['dbt_target'] as dbt_target,
        query_tags['@@dbt_core_version'] as dbt_core_version,
        query_tags['@@dbt_databricks_version'] as dbt_databricks_version,
        query_tags['env'] as tag_env,
        query_tags['team'] as tag_team,
        query_tags['project'] as tag_project,
        query_tags as raw_query_tags,

        -- Timing metrics (ms and seconds)
        total_duration_ms,
        round(coalesce(total_duration_ms, 0) / 1000.0, 3) as total_duration_sec,
        execution_duration_ms,
        round(coalesce(execution_duration_ms, 0) / 1000.0, 3) as execution_duration_sec,
        compilation_duration_ms,
        waiting_for_compute_duration_ms,
        waiting_at_capacity_duration_ms,

        -- Scan, spill, and write volume
        read_partitions,
        read_files,
        pruned_files,
        read_rows,
        produced_rows,
        read_bytes,
        written_bytes,
        written_rows,
        spilled_local_bytes,
        shuffle_read_bytes,
        error_message

    from tagged_queries

)

select *
from dbt_queries