{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","once","many"],
    )
}}



-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}



with dim_sessions as (
select event_date
     , session_id
     , user_id
     , application_environment
     , device_category
     , application_country
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)
, cust_data as (
	select a.*, ga_customer_id
	from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
	left join
	 {{ source('dat_core', 'dim_customer') }} b
	on a.webshop_customer_id = b.hyb_customer_id
	and report_date between date( {{ start_date }} ) and date( {{ end_date }} )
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
     , coalesce(case when c.status_group is null then 'na'
            when c.status_group !='nostatus' then c.status_group
            else 'na' end, 'na') as user_club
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
left join cust_data c on b.user_id = c.ga_customer_id
and a.event_date = c.report_date
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14
)


, dim_product_item_availability as (
select *
from {{ ref('dim_product_item_availability') }}
where report_date between date( {{ start_date }} ) and date( {{ end_date }} )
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