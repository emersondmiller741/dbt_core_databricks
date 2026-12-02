select
    s.ticket_number,
    d.calendar_date,
    d.year,
    d.month,
    s.customer_key,
    i.item_key,
    i.product_name,
    i.category,
    s.quantity,
    s.net_paid,
    s.net_profit
from {{ ref('stg_tpcds__store_sales') }} s
left join {{ ref('stg_tpcds__item') }} i
    on s.item_key = i.item_key
left join {{ ref('stg_tpcds__date_dim') }} d
    on s.sold_date_key = d.date_key