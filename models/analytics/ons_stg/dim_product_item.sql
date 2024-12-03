{{
    config(
      materialized='table',
      unique_key=['product_id','product_color_code','sap_style_id_with_cv_fallback'],
      tags=["starburst","level1"],
    )
}}


with luxury_designers as (
select distinct
       designer_id
from {{ source('dat_core', 'dim_designer') }}
where is_luxury = true
)


, first_online_date as (
select distinct
       product_variant_id
     , min(date(webshop_first_online_date)) as webshop_first_online_date
from {{ source('dat_core', 'dim_product_lifecycle') }}
group by 1
)

select *
     , lower(l2_mh_department) in ('apparel','shoes') as is_relevant_for_sizeselector
from (
select distinct
       a.product_id
     , a.product_color_code
     , a.sap_style_id_with_cv_fallback
     , min(c.webshop_first_online_date) as first_online_date
     , max(a.product_bundle) as product_bundle
     , max(a.product_online_category) as product_online_category
     , max(a.product_label) as product_label
     , max((case when a.is_women and a.is_men then 'unisex'
                 when a.is_women then 'women'
                 when a.is_men then 'men'
                 when a.is_boys or a.is_girls or a.is_babies then 'kids'
                 else 'unknown' 
            end)) as item_gender
     , max(a.product_name) as product_name
     , max(a.is_marketplace_fbbs) as is_marketplace_fbbs
     , max(a.is_marketplace_fbp) as is_marketplace_fbp
     , max(a.marketplace_partner) as marketplace_partner
     , max(a.is_sustainable) as is_sustainable
     , max(a.product_designer_id) as product_designer_id
     , max(a.product_designer) as product_designer
     , max(a.product_designer_cluster) as product_designer_cluster
     , max(b.designer_id is not null) as is_luxury
     , max(a.season_type) as season_type
     , max(a.vendor_code) as vendor_code
     , max(a.vendor_name) as vendor_name
     , max(a.product_main_category) as product_main_category
     , max(a.product_responsibility_area) as product_responsibility_area
     , max(a.l5_mh_merchandise_category) as product_merchandise_category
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
from {{ source('dat_core', 'dim_product_item') }} a
left join
     luxury_designers b
on cast(a.product_designer_id as int) = b.designer_id
left join
     first_online_date c
on a.product_variant_id = c.product_variant_id
group by 1,2,3
)