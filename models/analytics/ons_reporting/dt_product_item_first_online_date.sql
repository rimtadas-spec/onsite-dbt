{{
    config(
      materialized='table',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1"],
    )
}}


with first_date_online as (
select distinct
       product_id
     , sap_style_id_with_cv_fallback as product_color_code
     , min_by(date(online_date), modified_at) as first_online_date
from {{ source('dat_core', 'dim_product_item') }}
group by 1,2
)

select distinct
       a.event_date
     , a.product_id
     , a.product_color_code
     , b.first_online_date
     , cast(date_diff('day', b.first_online_date, a.event_date) as double) as days_online
from {{ ref('fct_pdp_metrics') }} a
left join
     first_date_online b
on a.product_id = b.product_id
and a.product_color_code = b.product_color_code