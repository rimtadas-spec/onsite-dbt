{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4"],
    )
}}


with dim_sessions as (
select event_date
     , session_id
     , application_environment
     , device_category
     , application_country
     , user_club
from {{ ref('dim_ga_sessions') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and date('2024-09-30')
{% endif %}
--
)

, base as (
select distinct
       a.event_date
     , a.product_id
     , a.product_color_code
     , a.item_list_name
     , a.item_list_is_luxury
     , a.with_active_filter
     , a.with_active_any_size_filter
     , a.with_active_size_filter
     , a.with_active_mysize_filter
     , a.with_size_recommender_profile
     , b.application_environment
     , b.device_category
     , b.application_country
     , b.user_club
     --
     , cast(count(distinct a.session_id) as double) as unique_item_views
     , cast(count(distinct case when a.count_open_sizeselector > 0 then a.session_id end) as double) as unique_sizeselector_opens
     , cast(count(distinct case when a.count_select_sizeselector > 0 then a.session_id end) as double) as unique_sizeselector_selects
     , cast(count(distinct case when a.count_addtocarts > 0 then a.session_id end) as double) as unique_addtocarts
     --
    --  , cast(sum(a.count_open_sizeselector) as double) as count_open_sizeselector
    --  , cast(sum(a.count_select_sizeselector) as double) as count_select_sizeselector
    --  , cast(sum(a.count_addtocarts) as double) as count_addtocarts
from {{ ref('fct_osf') }} a
left join dim_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2024-09-16') and date('2024-09-30')
{% endif %}
--
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14
)


, dim_product_item_availability as (
select *
from {{ ref('dim_product_item_availability') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    report_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    report_date between date('2024-09-16') and date('2024-09-30')
{% endif %}
--
)


select distinct
       a.*
     , b.first_online_date
     , b.is_sap_color
     , b.is_marketplace_fbbs
     , b.is_marketplace_fbp
     , b.is_sustainable
     , b.is_luxury
     , b.is_relevant_for_sizeselector
     , b.product_bundle
     , b.product_online_category
     , b.product_label
     , b.item_gender
     , b.product_name
     , b.marketplace_partner
     , b.product_designer_id
     , b.product_designer
     , b.product_designer_cluster
     , b.season_type
     , b.vendor_code
     , b.vendor_name
     , b.product_main_category
     , b.product_responsibility_area
     , b.product_type
     , b.article_hierarchy_1
     , b.article_hierarchy_2
     , b.article_hierarchy_3
     , b.article_hierarchy_1_code
     , b.article_hierarchy_2_code
     , b.article_hierarchy_3_code
     , b.l1_mh_company
     , b.l2_mh_department
     , b.l3_mh_sub_department
     , b.l4_mh_merchandise_class
     , b.l5_mh_merchandise_category
     , b.l1_mh_company_code
     , b.l2_mh_department_code
     , b.l3_mh_sub_department_code
     , b.l4_mh_merchandise_class_code
     , b.l5_mh_merchandise_category_code
     , c.size_availability_rate
     , c.is_reporting_relevant
from base a
--
left join
     {{ ref('dim_product_item') }} b
on a.product_id = b.product_id
and a.product_color_code = b.product_color_code
--
left join
     dim_product_item_availability c
on a.event_date = c.report_date
and a.product_id = c.product_id
and a.product_color_code = c.product_color_code