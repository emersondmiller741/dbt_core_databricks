select
    i_item_sk        as item_key,
    i_item_id        as item_id,
    i_product_name   as product_name,
    i_brand          as brand,
    i_category       as category,
    i_current_price  as current_price
from {{ source('tpcds', 'item') }}