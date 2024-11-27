{{
    config(
      materialized='table',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1"],
    )
}}


-- this is used for sap colours
with dim_sap_color as (
select distinct
       product_id
     , sap_style_id_with_cv_fallback
     , min(first_online_date) as first_online_date
from {{ ref('dim_product_item') }}
group by 1,2
)


-- this is used for historical data (before sap colours)
, dim_legacy_color as (
select distinct
       product_id
     , product_color_code
     , min(first_online_date) as first_online_date
from {{ ref('dim_product_item') }}
group by 1,2
)


-- this is used for preoduct_ids that don't have color code (we sometimes don't track it)
, dim_product_id as (
select distinct
       product_id
     , min(first_online_date) as first_online_date
from {{ ref('dim_product_item') }}
group by 1
)


select distinct
       a.event_date
     , a.product_id
     , a.product_color_code
     , coalesce(b1.first_online_date, b2.first_online_date, b3.first_online_date) as first_online_date
     , cast(date_diff('day', coalesce(b1.first_online_date, b2.first_online_date, b3.first_online_date), a.event_date) as double) as days_online
from {{ ref('fct_pdp_metrics') }} a
left join
     dim_sap_color b1
on a.product_id = b1.product_id
and a.product_color_code = b1.sap_style_id_with_cv_fallback
left join
     dim_legacy_color b2
on a.product_id = b2.product_id
and a.product_color_code = b2.product_color_code
left join
     dim_product_id b3
on a.product_id = b3.product_id