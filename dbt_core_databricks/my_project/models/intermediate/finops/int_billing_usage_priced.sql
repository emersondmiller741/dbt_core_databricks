{{
    config(
        materialized='incremental',
        incremental_strategy='merge',
        unique_key='record_id'
    )
}}

with usage as (

    select *
    from {{ ref('stg_system__billing_usage') }}
    {% if is_incremental() %}
    where usage_end_time >= (
        select coalesce(
            date_sub(max(usage_end_time), 2),
            timestamp('1970-01-01 00:00:00')
        )
        from {{ this }}
    )
    {% endif %}

),

list_prices as (

    select *
    from {{ ref('stg_system__billing_list_prices') }}

),

priced as (

    select
        u.record_id,
        u.account_id,
        u.workspace_id,
        u.sku_name,
        u.cloud,
        lp.currency_code,
        u.usage_unit,
        u.usage_type,
        u.billing_origin_product,
        u.record_type,
        u.usage_start_time,
        u.usage_end_time,
        u.usage_date,
        u.ingestion_date,
        u.usage_quantity,
        u.custom_tags,
        u.usage_metadata,
        u.identity_metadata,
        u.product_features,
        lp.price_start_time,
        lp.price_end_time,
        coalesce(
            lp.pricing.effective_list.default,
            lp.pricing.promotional.default,
            lp.pricing.default,
            cast(0 as decimal(38, 18))
        ) as effective_list_rate,
        u.usage_quantity * coalesce(
            lp.pricing.effective_list.default,
            lp.pricing.promotional.default,
            lp.pricing.default,
            cast(0 as decimal(38, 18))
        ) as estimated_list_cost

    from usage as u
    left join list_prices as lp
        on u.sku_name = lp.sku_name
        and u.cloud = lp.cloud
        and u.usage_start_time >= lp.price_start_time
        and (
            lp.price_end_time is null
            or u.usage_start_time < lp.price_end_time
        )

)

select *
from priced