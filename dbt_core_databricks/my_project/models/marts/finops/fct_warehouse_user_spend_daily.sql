{{
    config(
        materialized='incremental',
        incremental_strategy='delete+insert',
        unique_key='activity_date'
    )
}}

{% set lookback_days = 3 %}

with user_warehouse_daily as (

    select
        query_date as activity_date,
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
    {% if is_incremental() %}
      and query_date >= (
          select coalesce(date_sub(max(activity_date), {{ lookback_days }}), date('1970-01-01'))
          from {{ this }}
      )
    {% endif %}
    group by
        query_date,
        workspace_id,
        warehouse_id,
        coalesce(executed_by, 'unknown')

),

warehouse_totals as (

    select
        activity_date,
        workspace_id,
        warehouse_id,
        sum(user_execution_duration_ms) as warehouse_execution_duration_ms
    from user_warehouse_daily
    group by
        activity_date,
        workspace_id,
        warehouse_id

),

billing_daily as (

    select
        usage_date as activity_date,
        workspace_id,
        usage_metadata.warehouse_id as warehouse_id,
        sum(usage_quantity) as warehouse_net_dbus,
        sum(estimated_list_cost) as warehouse_net_estimated_list_cost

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

attributed_users as (

    select
        coalesce(u.activity_date, b.activity_date) as activity_date,
        coalesce(u.workspace_id, b.workspace_id) as workspace_id,
        coalesce(u.warehouse_id, b.warehouse_id) as warehouse_id,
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
            when coalesce(wt.warehouse_execution_duration_ms, 0) > 0
                then cast(u.user_execution_duration_ms as decimal(38, 12))
                    / cast(wt.warehouse_execution_duration_ms as decimal(38, 12))
            else cast(0 as decimal(38, 12))
        end as execution_time_share,
        coalesce(b.warehouse_net_dbus, cast(0 as decimal(38, 18))) * (
            case
                when coalesce(wt.warehouse_execution_duration_ms, 0) > 0
                    then cast(u.user_execution_duration_ms as decimal(38, 12))
                        / cast(wt.warehouse_execution_duration_ms as decimal(38, 12))
                else cast(0 as decimal(38, 12))
            end
        ) as attributed_dbus,
        coalesce(b.warehouse_net_estimated_list_cost, cast(0 as decimal(38, 18))) * (
            case
                when coalesce(wt.warehouse_execution_duration_ms, 0) > 0
                    then cast(u.user_execution_duration_ms as decimal(38, 12))
                        / cast(wt.warehouse_execution_duration_ms as decimal(38, 12))
                else cast(0 as decimal(38, 12))
            end
        ) as attributed_estimated_list_cost

    from user_warehouse_daily as u
    inner join warehouse_totals as wt
        on u.activity_date = wt.activity_date
        and u.workspace_id = wt.workspace_id
        and u.warehouse_id = wt.warehouse_id
    left join billing_daily as b
        on u.activity_date = b.activity_date
        and u.workspace_id = b.workspace_id
        and u.warehouse_id = b.warehouse_id

),

unattributed_warehouse_spend as (

    select
        b.activity_date,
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

    from billing_daily as b
    left join warehouse_totals as wt
        on b.activity_date = wt.activity_date
        and b.workspace_id = wt.workspace_id
        and b.warehouse_id = wt.warehouse_id
    where coalesce(wt.warehouse_execution_duration_ms, 0) = 0

)

select * from attributed_users
union all
select * from unattributed_warehouse_spend