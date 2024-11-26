{{
    config(
      materialized='table',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1"],
    )
}}


select distinct
       a.event_date
     , a.product_id
     , a.product_color_code
     , b.first_online_date
     , cast(date_diff('day', b.first_online_date, a.event_date) as double) as days_online
from {{ ref('fct_pdp_metrics') }} a
left join
     {{ ref('dim_product_item') }} b
on a.product_id = b.product_id
and a.product_color_code = b.product_color_code