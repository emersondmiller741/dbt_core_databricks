{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='statement_id'
    )
}}

with query_history as (

    select *
    from {{ ref('stg_system__query_history') }}
    {% if is_incremental() %}
    where coalesce(update_time, end_time, start_time) >= (
        select coalesce(
            date_sub(max(coalesce(update_time, end_time, start_time)), 1),
            timestamp('1970-01-01 00:00:00')
        )
        from {{ this }}
    )
    {% endif %}

),

tagged as (

    select
        statement_id,
        account_id,
        workspace_id,
        session_id,
        executed_by,
        executed_by_user_id,
        executed_as,
        executed_as_user_id,
        execution_status,
        statement_type,
        client_application,
        client_driver,
        compute,
        compute.warehouse_id as warehouse_id,
        query_source,
        query_tags,
        query_tags['dbt_invocation_id'] as dbt_invocation_id,
        query_tags['dbt_model'] as dbt_model,
        query_tags['env'] as tag_env,
        query_tags['team'] as tag_team,
        query_tags['project'] as tag_project,
        start_time,
        end_time,
        update_time,
        cast(start_time as date) as query_date,
        total_duration_ms,
        waiting_for_compute_duration_ms,
        waiting_at_capacity_duration_ms,
        execution_duration_ms,
        compilation_duration_ms,
        total_task_duration_ms,
        result_fetch_duration_ms,
        read_partitions,
        pruned_files,
        read_files,
        read_rows,
        produced_rows,
        read_bytes,
        read_io_cache_percent,
        from_result_cache,
        spilled_local_bytes,
        written_bytes,
        shuffle_read_bytes,
        written_rows,
        written_files,
        pruned_files_bytes,
        read_files_bytes,
        error_message

    from query_history

)

select *
from tagged