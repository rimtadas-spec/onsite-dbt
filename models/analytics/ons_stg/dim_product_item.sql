{{
    config(
      materialized='table',
      unique_key=['product_id','product_color_code'],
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
     , min(webshop_first_online_date) as webshop_first_online_date
from {{ source('dat_core', 'fct_webshop_online_product_history') }}
group by 1
)

/*
select distinct
       product_id
     , sap_style_id_with_cv_fallback as product_color_code
     , min_by(webshop_first_online_date, modified_at) as first_online_date
     , max_by(product_bundle,modified_at) as product_bundle
     , max_by(product_online_category,modified_at) as product_online_category
     , max_by(product_label,modified_at) as product_label
     , max_by((case when is_women and is_men then 'unisex'
                    when is_women then 'women'
                    when is_men then 'men'
                    when is_boys or is_girls or is_babies then 'kids'
                    else 'unknown' end), modified_at) as item_gender
     , max_by(product_name,modified_at) as product_name
     , max_by((case when is_marketplace_fbbs then 'Yes' else 'No' end), modified_at) as is_marketplace_fbbs
     , max_by((case when is_marketplace_fbp then 'Yes' else 'No' end),  modified_at) as is_marketplace_fbp
     , max_by(marketplace_partner, modified_at) as marketplace_partner
     , max_by((case when is_sustainable then 'Yes' else 'No' end), modified_at) as is_sustainable
     , max_by(product_designer_id, modified_at) as product_designer_id
     , max_by(product_designer, modified_at) as product_designer
     , max_by(product_designer_cluster, modified_at) as product_designer_cluster
     , max_by((case when b.designer_id is not null then 'Yes' else 'No' end), modified_at) as is_luxury
     , max_by(season_type, modified_at) as season_type
     , max_by(vendor_code, modified_at) as vendor_code
     , max_by(vendor_name, modified_at) as vendor_name
     , max_by(product_main_category, modified_at) as product_main_category
     , max_by(product_responsibility_area, modified_at) as product_responsibility_area
     , max_by(l5_mh_merchandise_category, modified_at) as product_merchandise_category
     , max_by(product_type, modified_at) as product_type
     --
     , max_by(article_hierarchy_1, modified_at) as article_hierarchy_1
     , max_by(article_hierarchy_2, modified_at) as article_hierarchy_2
     , max_by(article_hierarchy_3, modified_at) as article_hierarchy_3
     , max_by(article_hierarchy_1_code, modified_at) as article_hierarchy_1_code
     , max_by(article_hierarchy_2_code, modified_at) as article_hierarchy_2_code
     , max_by(article_hierarchy_3_code, modified_at) as article_hierarchy_3_code
     --
     , max_by(l1_mh_company, modified_at) as l1_mh_company
     , max_by(l2_mh_department, modified_at) as l2_mh_department
     , max_by(l3_mh_sub_department, modified_at) as l3_mh_sub_department
     , max_by(l4_mh_merchandise_class, modified_at) as l4_mh_merchandise_class
     , max_by(l5_mh_merchandise_category, modified_at) as l5_mh_merchandise_category
     , max_by(l1_mh_company_code, modified_at) as l1_mh_company_code
     , max_by(l2_mh_department_code, modified_at) as l2_mh_department_code
     , max_by(l3_mh_sub_department_code, modified_at) as l3_mh_sub_department_code
     , max_by(l4_mh_merchandise_class_code, modified_at) as l4_mh_merchandise_class_code
     , max_by(l5_mh_merchandise_category_code, modified_at) as l5_mh_merchandise_category_code
     --
from {{ source('dat_core', 'dim_product_item') }} a
left join
     luxury_designers b
on cast(a.product_designer_id as int) = b.designer_id
left join
     first_online_date c
on a.product_variant_id = c.product_variant_id
--
where not regexp_like(product_id,'\.') and length(product_id) =8
--
group by 1,2
*/


select distinct
       a.product_id
     , a.sap_style_id_with_cv_fallback as product_color_code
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
     , max((case when a.is_marketplace_fbbs then 'Yes' else 'No' end)) as is_marketplace_fbbs
     , max((case when a.is_marketplace_fbp then 'Yes' else 'No' end)) as is_marketplace_fbp
     , max(a.marketplace_partner) as marketplace_partner
     , max((case when a.is_sustainable then 'Yes' else 'No' end)) as is_sustainable
     , max(a.product_designer_id) as product_designer_id
     , max(a.product_designer) as product_designer
     , max(a.product_designer_cluster) as product_designer_cluster
     , max((case when b.designer_id is not null then 'Yes' else 'No' end)) as is_luxury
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
--
-- where not regexp_like(product_id,'\.') and length(product_id) =8
--
group by 1,2