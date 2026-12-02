select
    year,
    month,
    category,
    count(distinct ticket_number)  as order_count,
    sum(quantity)                  as units_sold,
    sum(net_paid)                  as revenue,
    sum(net_profit)                as profit
from {{ ref('int_store_sales_enriched') }}
where category is not null
group by year, month, category