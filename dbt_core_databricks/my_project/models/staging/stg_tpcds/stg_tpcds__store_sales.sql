select
    ss_ticket_number   as ticket_number,
    ss_sold_date_sk    as sold_date_key,
    ss_item_sk         as item_key,
    ss_customer_sk     as customer_key,
    ss_quantity        as quantity,
    ss_net_paid        as net_paid,
    ss_net_profit      as net_profit
from {{ source('tpcds', 'store_sales') }}