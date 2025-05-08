{{
    config(
      materialized='table',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2","bq"],
    )
}}



with dim_product_item as (
select distinct
       product_id
     , product_color_code
     -- when the first online date for a colour code is unavailable, fill in the min value for the product_id, if available
     , coalesce(min(first_online_date) over w1, min(first_online_date) over w2) as first_online_date
from {{ ref('dim_product_item') }}
window w1 as (partition by product_id, product_color_code)
     , w2 as (partition by product_id)
)


select distinct
       a.event_date
     , a.product_id
     , a.product_color_code
     , b.first_online_date
     , cast(date_diff('day', b.first_online_date, a.event_date) as double) as days_online
from {{ ref('fct_pdp_metrics') }} a
left join
     dim_product_item b
on a.product_id = b.product_id
and a.product_color_code = b.product_color_code