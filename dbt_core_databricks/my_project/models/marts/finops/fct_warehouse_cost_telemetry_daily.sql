{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='activity_date'
    )
}}

{% set lookback_days = 3 %}

with query_daily as (

    select
        query_date as activity_date,
        workspace_id,
        warehouse_id,
        count(*) as total_queries,
        count_if(execution_status = 'FINISHED') as finished_queries,
        count_if(execution_status = 'FAILED') as failed_queries,
        count_if(from_result_cache) as cached_queries,
        sum(total_duration_ms) as total_query_duration_ms,
        sum(execution_duration_ms) as total_execution_duration_ms,
        sum(waiting_for_compute_duration_ms) as total_waiting_compute_ms,
        sum(waiting_at_capacity_duration_ms) as total_waiting_capacity_ms,
        sum(read_bytes) as total_read_bytes,
        sum(written_bytes) as total_written_bytes,
        sum(spilled_local_bytes) as total_spilled_local_bytes

    from {{ ref('int_query_history_tagged') }}
    where warehouse_id is not null
    {% if is_incremental() %}
      and query_date >= (
          select coalesce(date_sub(max(activity_date), {{ lookback_days }}), date('1970-01-01'))
          from {{ this }}
      )
    {% endif %}
    group by
        query_date,
        workspace_id,
        warehouse_id

),

billing_daily as (

    select
        usage_date as activity_date,
        workspace_id,
        usage_metadata.warehouse_id as warehouse_id,
        sum(case when record_type = 'ORIGINAL' then usage_quantity else 0 end) as original_dbus,
        sum(usage_quantity) as net_dbus,
        sum(case when record_type = 'ORIGINAL' then estimated_list_cost else 0 end) as original_estimated_list_cost,
        sum(estimated_list_cost) as net_estimated_list_cost

    from {{ ref('int_billing_usage_priced') }}
    where usage_metadata.warehouse_id is not null
    {% if is_incremental() %}
      and usage_date >= (
          select coalesce(date_sub(max(activity_date), {{ lookback_days }}), date('1970-01-01'))
          from {{ this }}
      )
    {% endif %}
    group by
        usage_date,
        workspace_id,
        usage_metadata.warehouse_id

),

reconciled as (

    select
        coalesce(b.activity_date, q.activity_date) as activity_date,
        coalesce(b.workspace_id, q.workspace_id) as workspace_id,
        coalesce(b.warehouse_id, q.warehouse_id) as warehouse_id,
        coalesce(q.total_queries, 0) as total_queries,
        coalesce(q.finished_queries, 0) as finished_queries,
        coalesce(q.failed_queries, 0) as failed_queries,
        coalesce(q.cached_queries, 0) as cached_queries,
        coalesce(q.total_query_duration_ms, 0) as total_query_duration_ms,
        coalesce(q.total_execution_duration_ms, 0) as total_execution_duration_ms,
        coalesce(q.total_waiting_compute_ms, 0) as total_waiting_compute_ms,
        coalesce(q.total_waiting_capacity_ms, 0) as total_waiting_capacity_ms,
        coalesce(q.total_read_bytes, 0) as total_read_bytes,
        coalesce(q.total_written_bytes, 0) as total_written_bytes,
        coalesce(q.total_spilled_local_bytes, 0) as total_spilled_local_bytes,
        coalesce(b.original_dbus, cast(0 as decimal(38, 18))) as original_dbus,
        coalesce(b.net_dbus, cast(0 as decimal(38, 18))) as net_dbus,
        coalesce(b.original_estimated_list_cost, cast(0 as decimal(38, 18))) as original_estimated_list_cost,
        coalesce(b.net_estimated_list_cost, cast(0 as decimal(38, 18))) as net_estimated_list_cost,
        case
            when coalesce(q.total_execution_duration_ms, 0) > 0
                then coalesce(b.net_estimated_list_cost, cast(0 as decimal(38, 18)))
                    / (cast(q.total_execution_duration_ms as decimal(38, 6)) / 1000.0)
            else null
        end as estimated_list_cost_per_exec_sec

    from billing_daily as b
    full outer join query_daily as q
        on b.activity_date = q.activity_date
        and b.workspace_id = q.workspace_id
        and b.warehouse_id = q.warehouse_id

)

select *
from reconciled