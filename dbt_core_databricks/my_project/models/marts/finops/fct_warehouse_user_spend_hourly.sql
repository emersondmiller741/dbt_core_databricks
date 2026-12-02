{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='activity_hour'
    )
}}

{% set lookback_hours = 72 %}

with user_warehouse_hourly as (

    select
        date_trunc('hour', start_time) as activity_hour,
        workspace_id,
        warehouse_id,
        coalesce(executed_by, 'unknown') as executed_by,
        count(*) as total_queries,
        count_if(execution_status = 'FINISHED') as finished_queries,
        count_if(execution_status = 'FAILED') as failed_queries,
        count_if(from_result_cache) as cached_queries,
        sum(coalesce(total_duration_ms, 0)) as user_total_duration_ms,
        sum(coalesce(execution_duration_ms, 0)) as user_execution_duration_ms,
        sum(coalesce(read_bytes, 0)) as user_read_bytes,
        sum(coalesce(spilled_local_bytes, 0)) as user_spilled_local_bytes

    from {{ ref('int_query_history_tagged') }}
    where warehouse_id is not null
      and start_time is not null
    {% if is_incremental() %}
      and date_trunc('hour', start_time) >= (
          select coalesce(
              max(activity_hour) - interval {{ lookback_hours }} hours,
              timestamp('1970-01-01 00:00:00')
          )
          from {{ this }}
      )
    {% endif %}
    group by
        date_trunc('hour', start_time),
        workspace_id,
        warehouse_id,
        coalesce(executed_by, 'unknown')

),

warehouse_hourly_totals as (

    select
        activity_hour,
        workspace_id,
        warehouse_id,
        sum(user_execution_duration_ms) as warehouse_execution_duration_ms
    from user_warehouse_hourly
    group by
        activity_hour,
        workspace_id,
        warehouse_id

),

billing_hourly as (

    select
        date_trunc('hour', usage_start_time) as activity_hour,
        workspace_id,
        usage_metadata.warehouse_id as warehouse_id,
        sum(usage_quantity) as warehouse_net_dbus,
        sum(estimated_list_cost) as warehouse_net_estimated_list_cost

    from {{ ref('int_billing_usage_priced') }}
    where usage_metadata.warehouse_id is not null
      and usage_start_time is not null
    {% if is_incremental() %}
      and date_trunc('hour', usage_start_time) >= (
          select coalesce(
              max(activity_hour) - interval {{ lookback_hours }} hours,
              timestamp('1970-01-01 00:00:00')
          )
          from {{ this }}
      )
    {% endif %}
    group by
        date_trunc('hour', usage_start_time),
        workspace_id,
        usage_metadata.warehouse_id

),

attributed_users as (

    select
        u.activity_hour,
        cast(u.activity_hour as date) as activity_date,
        u.workspace_id,
        u.warehouse_id,
        u.executed_by,
        u.total_queries,
        u.finished_queries,
        u.failed_queries,
        u.cached_queries,
        u.user_total_duration_ms,
        u.user_execution_duration_ms,
        u.user_read_bytes,
        u.user_spilled_local_bytes,
        case
            when coalesce(wh.warehouse_execution_duration_ms, 0) > 0
                then cast(u.user_execution_duration_ms as decimal(38, 12))
                    / cast(wh.warehouse_execution_duration_ms as decimal(38, 12))
            else cast(0 as decimal(38, 12))
        end as execution_time_share,
        coalesce(b.warehouse_net_dbus, cast(0 as decimal(38, 18))) * (
            case
                when coalesce(wh.warehouse_execution_duration_ms, 0) > 0
                    then cast(u.user_execution_duration_ms as decimal(38, 12))
                        / cast(wh.warehouse_execution_duration_ms as decimal(38, 12))
                else cast(0 as decimal(38, 12))
            end
        ) as attributed_dbus,
        coalesce(b.warehouse_net_estimated_list_cost, cast(0 as decimal(38, 18))) * (
            case
                when coalesce(wh.warehouse_execution_duration_ms, 0) > 0
                    then cast(u.user_execution_duration_ms as decimal(38, 12))
                        / cast(wh.warehouse_execution_duration_ms as decimal(38, 12))
                else cast(0 as decimal(38, 12))
            end
        ) as attributed_estimated_list_cost

    from user_warehouse_hourly as u
    inner join warehouse_hourly_totals as wh
        on u.activity_hour = wh.activity_hour
        and u.workspace_id = wh.workspace_id
        and u.warehouse_id = wh.warehouse_id
    left join billing_hourly as b
        on u.activity_hour = b.activity_hour
        and u.workspace_id = b.workspace_id
        and u.warehouse_id = b.warehouse_id

),

unattributed_warehouse_spend as (

    select
        b.activity_hour,
        cast(b.activity_hour as date) as activity_date,
        b.workspace_id,
        b.warehouse_id,
        '__unattributed_warehouse_idle__' as executed_by,
        0 as total_queries,
        0 as finished_queries,
        0 as failed_queries,
        0 as cached_queries,
        0 as user_total_duration_ms,
        0 as user_execution_duration_ms,
        0 as user_read_bytes,
        0 as user_spilled_local_bytes,
        cast(1 as decimal(38, 12)) as execution_time_share,
        b.warehouse_net_dbus as attributed_dbus,
        b.warehouse_net_estimated_list_cost as attributed_estimated_list_cost

    from billing_hourly as b
    left join warehouse_hourly_totals as wh
        on b.activity_hour = wh.activity_hour
        and b.workspace_id = wh.workspace_id
        and b.warehouse_id = wh.warehouse_id
    where coalesce(wh.warehouse_execution_duration_ms, 0) = 0

)

select * from attributed_users
union all
select * from unattributed_warehouse_spend