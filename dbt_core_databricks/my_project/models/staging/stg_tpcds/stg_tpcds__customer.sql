select
    c_customer_sk    as customer_key,
    c_customer_id    as customer_id,
    c_first_name     as first_name,
    c_last_name      as last_name,
    c_birth_year     as birth_year,
    c_email_address  as email
from {{ source('tpcds', 'customer') }}