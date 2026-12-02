with spend as (
    select
        customer_key,
        count(distinct ticket_number)  as order_count,
        sum(net_paid)                  as lifetime_revenue
    from {{ ref('int_store_sales_enriched') }}
    where customer_key is not null
    group by customer_key
)

select
    c.customer_key,
    c.first_name,
    c.last_name,
    c.email,
    coalesce(s.order_count, 0)       as order_count,
    coalesce(s.lifetime_revenue, 0)  as lifetime_revenue
from {{ ref('stg_tpcds__customer') }} c
left join spend s
    on c.customer_key = s.customer_key