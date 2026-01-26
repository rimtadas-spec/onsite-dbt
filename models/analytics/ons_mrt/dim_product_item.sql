{{
    config(
      materialized='table',
      unique_key=['product_id','product_color_code'],
      tags=["starburst","level1","once","many"],
    )
}}



-- get luxury designers
with luxury_designers as (
select designer_id
from {{ source('dat_core', 'dim_designer') }}
where is_luxury = true
group by 1
)

-- get first online date per variation id
, first_online_date as (
select product_variant_id
     , min(date(webshop_first_online_date)) as webshop_first_online_date--previously used
     , min(date(first_listed_date)) as first_listed_date
from {{ source('dat_core', 'dim_product_lifecycle') }}
group by 1
)


-- get product data for legacy colour codes
, legacy_colour as (
select product_id
     , product_color_code
     , product_color_code as product_color_code_legacy
     , product_color
     , product_variant_id
     , false as is_sap_color
     , product_bundle
     , product_online_category
     , product_label
     , case when is_women and is_men then 'unisex'
            when is_women then 'women'
            when is_men then 'men'
            when is_boys or is_girls or is_babies then 'kids'
            else 'unknown' 
       end as item_gender
     , product_name
     , is_marketplace_fbbs
     , is_marketplace_fbp
     , marketplace_partner
     , is_sustainable
     , product_designer_id
     , product_designer
     , product_designer_cluster
     , season_type
     , vendor_code
     , vendor_name
     , product_main_category
     , product_responsibility_area
     , product_type
     , article_hierarchy_1
     , article_hierarchy_2
     , article_hierarchy_3
     , article_hierarchy_1_code
     , article_hierarchy_2_code
     , article_hierarchy_3_code
     , l1_mh_company
     , l2_mh_department
     , l3_mh_sub_department
     , l4_mh_merchandise_class
     , l5_mh_merchandise_category
     , l1_mh_company_code
     , l2_mh_department_code
     , l3_mh_sub_department_code
     , l4_mh_merchandise_class_code
     , l5_mh_merchandise_category_code
     , vendor_primary_size
     , vendor_secondary_size
     , supply_seasonality
     , supply_seasonality_group
     , selling_season
     , product_pricyness_rrp
     , product_pricyness_sales_price
from {{ source('dat_core', 'dim_product_item') }}
)

-- get product data from sap colour codes
, sap_colour as (
select product_id
     , sap_style_id_with_cv_fallback as product_color_code
     , product_color_code as product_color_code_legacy
     , product_color
     , product_variant_id
     , true as is_sap_color
     , product_bundle
     , product_online_category
     , product_label
     , case when is_women and is_men then 'unisex'
            when is_women then 'women'
            when is_men then 'men'
            when is_boys or is_girls or is_babies then 'kids'
            else 'unknown' 
       end as item_gender
     , product_name
     , is_marketplace_fbbs
     , is_marketplace_fbp
     , marketplace_partner
     , is_sustainable
     , product_designer_id
     , product_designer
     , product_designer_cluster
     , season_type
     , vendor_code
     , vendor_name
     , product_main_category
     , product_responsibility_area
     , product_type
     , article_hierarchy_1
     , article_hierarchy_2
     , article_hierarchy_3
     , article_hierarchy_1_code
     , article_hierarchy_2_code
     , article_hierarchy_3_code
     , l1_mh_company
     , l2_mh_department
     , l3_mh_sub_department
     , l4_mh_merchandise_class
     , l5_mh_merchandise_category
     , l1_mh_company_code
     , l2_mh_department_code
     , l3_mh_sub_department_code
     , l4_mh_merchandise_class_code
     , l5_mh_merchandise_category_code
     , vendor_primary_size
     , vendor_secondary_size
     , supply_seasonality
     , supply_seasonality_group
     , selling_season
     , product_pricyness_rrp
     , product_pricyness_sales_price
from {{ source('dat_core', 'dim_product_item') }}
where length(sap_style_id_with_cv_fallback) > 2
)

-- concatenate legacy and sap colour codes
, base as (
select * from legacy_colour
union distinct
select * from sap_colour
)

-- normalise product level data on product_id and product_colour_code level
, dim_product_item as (
select a.product_id
     , a.product_color_code
     , a.product_color_code_legacy
     , a.product_color
     --
     , min(c.webshop_first_online_date) as first_online_date
     , min(c.first_listed_date) as first_listed_date
     --
     , max(is_sap_color) as is_sap_color
     , max(a.is_marketplace_fbbs) as is_marketplace_fbbs
     , max(a.is_marketplace_fbp) as is_marketplace_fbp
     , max(a.is_sustainable) as is_sustainable
     , max(b.designer_id is not null) as is_luxury
     , max(lower(a.l2_mh_department)) in ('apparel','shoes') as is_relevant_for_sizeselector
     --
     , max(a.product_bundle) as product_bundle
     , max(a.product_online_category) as product_online_category
     , max(a.product_label) as product_label
     , max(a.item_gender) as item_gender
     , max(a.product_name) as product_name
     , max(a.marketplace_partner) as marketplace_partner
     , max(a.product_designer_id) as product_designer_id
     , max(a.product_designer) as product_designer
     , max(a.product_designer_cluster) as product_designer_cluster
     , max(a.season_type) as season_type
     , max(a.vendor_code) as vendor_code
     , max(a.vendor_name) as vendor_name
     , max(a.product_main_category) as product_main_category
     , max(a.product_responsibility_area) as product_responsibility_area
     , max(a.product_type) as product_type
     --
     , max(a.article_hierarchy_1) as article_hierarchy_1
     , max(a.article_hierarchy_2) as article_hierarchy_2
     , max(a.article_hierarchy_3) as article_hierarchy_3
     , max(a.article_hierarchy_1_code) as article_hierarchy_1_code
     , max(a.article_hierarchy_2_code) as article_hierarchy_2_code
     , max(a.article_hierarchy_3_code) as article_hierarchy_3_code
     --
     , max(a.l1_mh_company) as l1_mh_company
     , max(a.l2_mh_department) as l2_mh_department
     , max(a.l3_mh_sub_department) as l3_mh_sub_department
     , max(a.l4_mh_merchandise_class) as l4_mh_merchandise_class
     , max(a.l5_mh_merchandise_category) as l5_mh_merchandise_category
     , max(a.l1_mh_company_code) as l1_mh_company_code
     , max(a.l2_mh_department_code) as l2_mh_department_code
     , max(a.l3_mh_sub_department_code) as l3_mh_sub_department_code
     , max(a.l4_mh_merchandise_class_code) as l4_mh_merchandise_class_code
     , max(a.l5_mh_merchandise_category_code) as l5_mh_merchandise_category_code
     --
     , max(a.vendor_primary_size) as vendor_primary_size
     , max(a.vendor_secondary_size) as vendor_secondary_size
     , max(a.supply_seasonality) as supply_seasonality
     , max(a.supply_seasonality_group) as supply_seasonality_group
     , max(a.selling_season) as selling_season
     , max(a.product_pricyness_rrp) as product_pricyness_rrp
     , max(a.product_pricyness_sales_price) as product_pricyness_sales_price
from base a
left join
     luxury_designers b
on a.product_designer_id = b.designer_id
left join
     first_online_date c
on a.product_variant_id = c.product_variant_id
group by 1,2,3,4
)


-- get discount rates and calculate first, latest and max disount details
-- first -> the first discount date/rate (data goes back to 2023.11.23 at the moment)
-- latest -> the last application discount date/rate - the date refers to the when the discount rate became active
-- max -> the maximum discount date available in the data
, discount_data as (
select distinct
	  product_id
	, product_color_code
	, min(report_date) over (partition by product_id, product_color_code) as first_discount_date
	, first_value(discount_rate) over (partition by product_id, product_color_code order by report_date) as first_discount_rate
	, max(discount_change_date) over (partition by product_id, product_color_code) as latest_discount_date
	, first_value(discount_rate) over (partition by product_id, product_color_code order by report_date desc) as latest_discount_rate
	, max(report_date) over (partition by product_id, product_color_code) as max_discount_date
from (
      select report_date
      	 , product_id
      	 , product_color_code
      	 , discount_rate
      	 , case when lag(discount_rate, 1) over (partition by product_id, product_color_code order by report_date) != discount_rate then report_date end as discount_change_date
      from {{ ref('dim_product_item_discount') }}
     )
)


-- get fron end with vendor size item ids
, fe_vendor_size_items as (
select item_id
	, try(split_part(item_id,'__',1)) as product_id
	, try(split_part(item_id,'__',2)) as product_color_code
from {{ ref('ga_events') }}
where event_date >= date'2025-05-26'
and event_name = 'view_item'
and with_vendor_size = true
and item_id is not null
group by 1
)


-- append the discount data to product data
select 'starburst' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.*
     , date(b.first_discount_date) as first_discount_date
     , b.first_discount_rate
     , date(b.latest_discount_date) as latest_discount_date
     , b.latest_discount_rate
     , date(b.max_discount_date) as max_discount_date
     , c.product_id is not null as with_vendor_size
from dim_product_item a
left join discount_data b        on a.product_id = b.product_id and a.product_color_code = b.product_color_code
left join fe_vendor_size_items c on a.product_id = c.product_id and a.product_color_code = c.product_color_code