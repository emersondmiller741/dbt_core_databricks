select
    d_date_sk  as date_key,
    d_date     as calendar_date,
    d_year     as year,
    d_moy      as month
from {{ source('tpcds', 'date_dim') }}