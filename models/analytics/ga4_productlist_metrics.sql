{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level1","bq1","many"],
	  on_schema_change='append_new_columns',
    )
}}



with ga4 as (
select 'GA4' as ga_source
     , event_date
     , item_list_name
     , case when lower(is_luxury) in ('1','true') then 'true'
            when lower(is_luxury) in ('0','false') then 'false'
            else 'false'
       end is_luxury
     , search_source
     , userclub
     , applicationcountry
     , applicationenvironment
     , user_daysSinceRegistration
     , user_registrationsource
     , cast(sessions_view as double) as sessions_view
     , cast(sessions_productclick as double) as sessions_productclick
     , cast(sessions_a2c as double) as sessions_a2c
     , cast(sessions_a2w as double) as sessions_a2w
     , cast(sessions_transaction as double) as sessions_transaction
     , cast(total_product_impressions as double) as total_product_impressions
     , cast(productclicks as double) as productclicks
     , cast(addtocart as double) as addtocart
     , cast(addtowishlist as double) as addtowishlist
     , cast(transactions as double) as transactions
     , cast(users_view as double) as users_view
     , cast(users_productclick as double) as users_productclick
     , cast(users_a2c as double) as users_a2c
     , cast(users_a2w as double) as users_a2w
     , cast(users_transaction as double) as users_transaction
     , cast(distinct_item_impressions as double) as distinct_item_impressions
     , cast(0 as double) as impressions
     , cast(0 as double) as total_discount_rate
     , cast(sessions_w_filter_view as double) as sessions_w_filter_view
     , cast(sessions_w_filter_productclick as double) as sessions_w_filter_productclick
     , cast(sessions_w_filter_a2c as double) as sessions_w_filter_a2c
     , cast(sessions_w_filter_a2w as double) as sessions_w_filter_a2w
     , cast(sessions_w_filter_transaction as double) as sessions_w_filter_transaction
     , cast(productclicks_w_filter as double) as productclicks_w_filter
     , cast(addtocart_w_filter as double) as addtocart_w_filter
     , cast(addtowishlist_w_filter as double) as addtowishlist_w_filter
     , cast(transactions_w_filter as double) as transactions_w_filter
     , cast(users_w_filter_view as double) as users_w_filter_view
     , cast(users_w_filter_productclick as double) as users_w_filter_productclick
     , cast(users_w_filter_a2c as double) as users_w_filter_a2c
     , cast(users_w_filter_a2w as double) as users_w_filter_a2w
     , cast(users_w_filter_transaction as double) as users_w_filter_transaction
     , cast(total_product_impressions_w_filter as double) as total_product_impressions_w_filter
     , cast(distinct_item_impressions_w_filter as double) as distinct_item_impressions_w_filter
     , applicationlanguage
from {{ source('ga4_reporting', 'productlist_metrics') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-12-08') and {{var("end_dt_1")}}
{% endif %}
)


-- STEP 2: CREATE IMPRESSIONS DATASET

-- We need number of impressions and discount rate per day.
-- For this we must first aggregate on color code level and day level
, impressions as (
select event_date
     , lower(item_list_name) as item_list_name
     , is_luxury
     , try(split(item_id,'__')[1]) as product_id
     , try(split(item_id,'__')[2]) as product_color_code
     , cast(impressions as double) as impressions
from {{ source('ga4_reporting', 'productlist_impressions') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-12-08') and {{var("end_dt_1")}}
{% endif %}
)

-- Get daily discount rates from inventory table
, discountrates as (
select a.report_date
     , a.product_id
     , p.product_color_code
     , cast(max(AMT_RRP) as double) as AMT_RRP
     , cast(max(AMT_SALES_PRICE) as double) as AMT_SALES_PRICE
from {{ source('dat_core', 'fct_product_inventory_variant') }} a
left join
     {{ source('dat_core', 'dim_product_item') }} p 
on a.product_variant_id = p.product_variant_id
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.report_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.report_date between date('2024-12-08') and {{var("end_dt_1")}}
{% endif %}
group by 1,2,3
)

-- Join the discount rates to the impressions table
-- Aggregate the impressions, get rid of the product level and instead get total number of impressions and total discount rate
-- Prepare the impressions dataset to the same structure as the base productlistmetrics dataset
, impressions_final as (
select 'GA4' as ga_source
     , event_date
     , item_list_name
     , is_luxury
     , '' as search_source
     , '' as userclub
     , '' as applicationcountry
     , '' as applicationenvironment
     , '' as user_daysSinceRegistration
     , '' as user_registrationsource
     , cast(0 as double) as sessions_view
     , cast(0 as double) as sessions_productclick
     , cast(0 as double) as sessions_a2c
     , cast(0 as double) as sessions_a2w
     , cast(0 as double) as sessions_transaction
     , cast(0 as double) as total_product_impressions
     , cast(0 as double) as productclicks
     , cast(0 as double) as addtocart
     , cast(0 as double) as addtowishlist
     , cast(0 as double) as transactions
     , cast(0 as double) as users_view
     , cast(0 as double) as users_productclick
     , cast(0 as double) as users_a2c
     , cast(0 as double) as users_a2w
     , cast(0 as double) as users_transaction
     , cast(0 as double) as distinct_item_impressions
     , sum(impressions) as impressions
     , sum(total_discount_rate) as total_discount_rate
     , cast(0 as double) as sessions_w_filter_view
     , cast(0 as double) as sessions_w_filter_productclick
     , cast(0 as double) as sessions_w_filter_a2c
     , cast(0 as double) as sessions_w_filter_a2w
     , cast(0 as double) as sessions_w_filter_transaction
     , cast(0 as double) as productclicks_w_filter
     , cast(0 as double) as addtocart_w_filter
     , cast(0 as double) as addtowishlist_w_filter
     , cast(0 as double) as transactions_w_filter
     , cast(0 as double) as users_w_filter_view
     , cast(0 as double) as users_w_filter_productclick
     , cast(0 as double) as users_w_filter_a2c
     , cast(0 as double) as users_w_filter_a2w
     , cast(0 as double) as users_w_filter_transaction
     , cast(0 as double) as total_product_impressions_w_filter
     , cast(0 as double) as distinct_item_impressions_w_filter
     , '' as applicationlanguage
from (
      select a.*
           , dr.AMT_RRP
           , dr.AMT_SALES_PRICE
           , cast(dr.amt_rrp - dr.AMT_SALES_PRICE as double) / cast(dr.amt_rrp as double) as discount_rate
           , cast(dr.amt_rrp - dr.AMT_SALES_PRICE as double) / cast(dr.amt_rrp as double) * impressions as total_discount_rate
      from impressions a
      left join 
           discountrates dr 
      on a.event_date = dr.report_date
      and a.product_id = dr.product_id
      and a.product_color_code = dr.product_color_code
     )
group by 2,3,4
)


-- Merge all data tables
, merged as (
select * from ga4
union all
select * from impressions_final
)

-- join designer dimensions
select a.ga_source
, a.event_date
, a.item_list_name
, a.is_luxury
, a.search_source
, a.userclub
, a.applicationcountry
, a.applicationenvironment
, a.user_dayssinceregistration
, a.user_registrationsource
, a.sessions_view
, a.sessions_productclick
, a.sessions_a2c
, a.sessions_a2w
, a.sessions_transaction
, a.total_product_impressions
, a.productclicks
, a.addtocart
, a.addtowishlist
, a.transactions
, a.users_view
, a.users_productclick
, a.users_a2c
, a.users_a2w
, a.users_transaction
, a.distinct_item_impressions
, a.impressions
, a.total_discount_rate
, a.sessions_w_filter_view
, a.sessions_w_filter_productclick
, a.sessions_w_filter_a2c
, a.sessions_w_filter_a2w
, a.sessions_w_filter_transaction
, a.productclicks_w_filter
, a.addtocart_w_filter
, a.addtowishlist_w_filter
, a.transactions_w_filter
, a.users_w_filter_view
, a.users_w_filter_productclick
, a.users_w_filter_a2c
, a.users_w_filter_a2w
, a.users_w_filter_transaction
, a.total_product_impressions_w_filter
, a.distinct_item_impressions_w_filter

, b.designer_name
, b.is_luxury as is_luxury_designer
, b.product_designer_cluster
, a.applicationlanguage
from merged a
left join 
     {{ source('dat_core', 'dim_designer') }} b
on try_cast(split_part(a.item_list_name, '/', 3) as varchar) = cast(b.designer_id as varchar)