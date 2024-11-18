{{
    config(
      materialized='table',
      unique_key='report_date',
      properties={"partitioning": "ARRAY['report_date']"},
      tags=["starburst","level1"],
    )
}}



-- get the discountrates
select distinct
       'starburst' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.report_date
     , a.product_id
     , p.sap_style_id_with_cv_fallback as product_color_code
     -- , p.product_variant_id
     , cast(max(AMT_RRP) as double) as amt_rrp
     , cast(max(AMT_SALES_PRICE) as double) as amt_sales_price
     , cast(max(AMT_RRP)-max(AMT_SALES_PRICE) as double) / cast(max(AMT_RRP) as double) as discount_rate
from {{ source('dat_core', 'fct_product_inventory_variant') }} a
left join 
     {{ source('dat_core', 'dim_product_item') }} p 
on a.product_variant_id = p.product_variant_id
where a.report_date >= date'2023-11-01'
group by 3,4,5

union distinct

-- get discountrates for cp
select distinct
       'starburst' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.report_date
     , p.product_id
     , p.sap_style_id_with_cv_fallback as product_color_code
     -- , p.product_variant_id
     , cast(max(RRP.AMT_ITEM_PRICE) as double) as amt_rrp
     , cast(max(PH.amt_item_price) as double) as amt_sales_price
     , cast(max(RRP.AMT_ITEM_PRICE)-max(PH.amt_item_price) as double) / cast(max(RRP.AMT_ITEM_PRICE) as double) as discount_rate
from iceberg.dat_core.fct_cp_product_inventory_variant a
left join 
     {{ source('dat_core', 'dim_product_item') }} p 
on a.product_variant_id = p.product_variant_id
left join 
     {{ source('dat_core', 'fct_item_sales_price_history') }} ph 
on a.product_variant_id = ph.product_variant_id and a.report_date between ph.start_date and ph.end_date
left join 
     {{ source('dat_core', 'fct_item_rrp_history') }} RRP 
on a.product_variant_id = RRP.product_variant_id and a.report_date between RRP.start_date and RRP.end_date
--
where a.report_date >= date'2023-11-01'
and a.is_online_available
group by 3,4,5
