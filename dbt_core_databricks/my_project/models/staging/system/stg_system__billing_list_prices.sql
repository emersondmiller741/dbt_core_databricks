

with source as (

    select * from {{ source('databricks_billing', 'billing_list_prices') }}

),

renamed as (

    select  account_id, price_start_time, price_end_time, sku_name, cloud, currency_code, usage_unit, pricing

    from source

)

select * from renamed

