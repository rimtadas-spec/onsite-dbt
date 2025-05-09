{{
    config(
      materialized='table',
      unique_key='report_date',
      properties={"partitioning": "ARRAY['report_date']"},
      tags=["starburst","level0","once","many"],
    )
}}


-- get product dimensions
with dim_product_item as (
select distinct
       product_id
     , product_variant_id
     , product_color_code
     , sap_style_id_with_cv_fallback
     , product_color
from {{ source('dat_core', 'dim_product_item') }}
)

-- get the discountrates
, discount_rates as (
select a.report_date
     , a.product_id
     , a.product_variant_id
     , p.product_color_code
     , p.sap_style_id_with_cv_fallback
     , p.product_color
     --
     , a.amt_rrp
     , a.amt_sales_price
from {{ source('dat_core', 'fct_product_inventory_variant') }} a
left join 
     dim_product_item p 
on a.product_variant_id = p.product_variant_id
where a.report_date >= date'2023-11-01'
)

-- get discountrates for cp
, discount_rates_cp as (
select distinct
       a.report_date
     , p.product_id
     , a.product_variant_id
     , p.product_color_code
     , p.sap_style_id_with_cv_fallback
     , p.product_color
     --
     , rrp.amt_item_price as amt_rrp
     , ph.amt_item_price as amt_sales_price
from {{ source('dat_core', 'fct_cp_product_inventory_variant') }} a
left join
     dim_product_item p
on a.product_variant_id = p.product_variant_id
left join 
     {{ source('dat_core', 'fct_item_sales_price_history') }} ph 
on a.product_variant_id = ph.product_variant_id and a.report_date between ph.start_date and ph.end_date
left join 
     {{ source('dat_core', 'fct_item_rrp_history') }} rrp 
on a.product_variant_id = rrp.product_variant_id and a.report_date between rrp.start_date and rrp.end_date
--
where a.report_date >= date'2023-11-01'
and a.is_online_available
)

-- put all discount rate data together
, discount_rates_all as (
select * from discount_rates
union distinct
select * from discount_rates_cp
)

-- construct base data
-- split the unique legacy and sap color codes per product_id and per report date
, base as (
select distinct
       report_date
     , product_id
     , product_color_code
     , product_color_code as product_color_code_legacy
     , product_color
     , false as is_sap_color
     , amt_rrp
     , amt_sales_price
from discount_rates_all

union distinct

select distinct
       report_date
     , product_id
     , sap_style_id_with_cv_fallback as product_color_code
     , product_color_code as product_color_code_legacy
     , product_color
     , true as is_sap_color
     , amt_rrp
     , amt_sales_price
from discount_rates_all
where length(sap_style_id_with_cv_fallback) > 2 -- sap colours only
)


-- normalise the data per day, id and color_code
-- this is needed as some product_variant_ids may have multiple product_color_code values
-- for example, check the non-normalised data for report_date = date'2023-11-01' and product_id = '30036132' and product_color_code = '76'
select 'starburst' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , report_date
     , product_id
     , product_color_code
     , product_color_code_legacy
     , product_color
     , is_sap_color
     --
     , cast(approx_percentile(amt_rrp, 0.5) as double) as amt_rrp
     , cast(approx_percentile(amt_sales_price, 0.5) as double) as amt_sales_price
     --
     , cast(approx_percentile(amt_rrp, 0.5) - approx_percentile(amt_sales_price, 0.5) as double) / cast(approx_percentile(amt_rrp, 0.5) as double) as discount_rate
from base
group by 3,4,5,6,7,8