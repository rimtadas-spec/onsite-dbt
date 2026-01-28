{{
    config(
      unique_key='_timestamp',
      properties={"partitioning": "ARRAY['day(_timestamp)']"},
      tags=["starburst","level7","many"],
    )
}}



{% set start_date = var("start_dt_43") %}
{% set end_date = var("end_dt_1") %}



with extrapolation as (
    select order_date
	 , customer_country_code
	 , cast(sum(case when with_attribution_touch then amt_nmv_anticipated_attributed_first_touch end) as double) / cast(sum(amt_nmv_anticipated_attributed_first_touch) as double) as share_amt_nmv_anticipated_attributed_tracked
	 , cast(sum(case when with_attribution_touch then amt_nmv_before_return_attributed_first_touch end) as double) / cast(sum(amt_nmv_before_return_attributed_first_touch) as double) as share_amt_nmv_before_return_attributed_tracked
	 , cast(sum(case when with_attribution_touch then amt_pc_2_reported_anticipated_attributed_first_touch end) as double) / cast(sum(amt_pc_2_reported_anticipated_attributed_first_touch) as double) as share_amt_pc_2_reported_anticipated_attributed_tracked
	 , cast(sum(case when with_attribution_touch then qty_items_sold_attributed_first_touch end) as double) / cast(sum(qty_items_sold_attributed_first_touch) as double) as share_qty_items_sold_attributed_tracked
	 , cast(sum(case when with_attribution_touch then qty_items_sold_anticipated_attributed_first_touch end) as double) / cast(sum(qty_items_sold_anticipated_attributed_first_touch) as double) as share_qty_items_sold_anticipated_attributed_tracked
	 , cast(sum(case when with_attribution_touch then amt_discount_plus_voucher_attributed_first_touch end) as double) / cast(sum(amt_discount_plus_voucher_attributed_first_touch) as double) as share_amt_discount_plus_voucher_attributed_tracked
	 , cast(sum(case when with_attribution_touch then amt_nmv_at_rrp_attributed_first_touch end) as double) / cast(sum(amt_nmv_at_rrp_attributed_first_touch) as double) as share_amt_nmv_at_rrp_attributed_tracked
     , CAST(SUM(CASE WHEN with_attribution_touch THEN amt_nmv_after_discount_attributed_first_touch END) AS DOUBLE) / CAST(SUM(amt_nmv_after_discount_attributed_first_touch) AS DOUBLE) AS share_amt_nmv_after_discount_attributed_tracked

from  {{ ref('fct_product_revenue_attribution') }}
where order_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)
, assignments as (
    select distinct min(date(start_timestamp_utc)) as start_date
     , user_id
     , experiment_id
     , variation_id
    from iceberg.ons_analytics_mrt.dim_growthbook_experiment_assignment
    group by 2,3,4)
    , dup_variation as (
    select user_id
    , experiment_id
    , count(distinct variation_id) as no_of_variations
    from assignments
    group by 1,2)
    , gb_assignment as (
    select start_date
    , a.user_id
    , a.experiment_id
    , variation_id
    , no_of_variations>1 as double_assignment
    from
    assignments a
    left join
    dup_variation b
    on a.user_id = b.user_id
    and a.experiment_id = b.experiment_id
    )
select 
max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
--a.hyb_customer_id
--, a.ga_customer_id 
, experiment_id
, cast(variation_id as integer) as variation_id
, double_assignment
--, 
, application_country_id as customer_country_code_id
, case when customer_gender like 'male' or customer_gender like 'men' then 1
    when customer_gender like 'female' or  customer_gender like 'women'  then 2
    when customer_gender like 'kids' then 3
    else 999 end as customer_gender_id
, customer_registration_channel
, case when regexp_like(order_application_environment,'(?i)web') then 1
	    when regexp_like(order_application_environment,'(?i)app_i') then 2
	    when regexp_like(order_application_environment,'(?i)app_android') then 3
	    else 999 end as order_application_environment_id
, e.device_category_id as order_device_category_id
, coalesce(user_club_id, 8) as customer_club_id
--, cohort_timestamp_utc
, a.order_date
, cast(a.order_date as timestamp) as _timestamp
--, order_code
, product_id
--, product_color_code
--, sap_style_id_with_cv_fallback
--, product_variant_id
--, order_timestamp_utc
, a.event_date
, item_id as touch_item_id
--, item_list_id
, item_list_index
, item_list_is_luxury
, search_source
, item_list_name_1
, item_list_name_2
, item_list_name_3
, item_list_name
, creative_name
, promotion_id
, is_homefeed_element_click
, homefeed_element
, case when regexp_like(application_environment,'(?i)web') then 1
	    when regexp_like(application_environment,'(?i)app_i') then 2
	    when regexp_like(application_environment,'(?i)app_android') then 3
	    else 999 end as application_environment_id
, f.device_category_id
, application_language
, first_traffic_campaign
, first_traffic_medium
, first_traffic_source
, item_list_grp as item_list_type
, days_before_transaction
, with_attribution_touch
, filter_group
, attribution_level_1
, attribution_grouped
, case when gender like 'male' or gender like 'men' then 1
    when gender like 'female' or  gender like 'women'  then 2
    when gender like 'kids' then 3
    else 999 end as item_list_gender
, category_level_1
, category_level_2
, category_level_3
, category_levels
, story_id
, coalesce(designer_id, 'undefined') as designer_id
, has_search_result
, search_term
, search_term_word_count
, customer_segment as latest_ltv_segment
, concat(cast(a.event_date as varchar), product_id) as product_event_date_key

, sum(case when (amt_nmv_anticipated_attributed_first_touch) = 0 or share_amt_nmv_anticipated_attributed_tracked = 0 
    then (amt_nmv_anticipated_attributed_first_touch) 
    else (amt_nmv_anticipated_attributed_first_touch)/share_amt_nmv_anticipated_attributed_tracked end)
 as amt_nmv_anticipated_attributed_first_touch--_extrapolated
--, sum(amt_nmv_anticipated_attributed_first_touch) as amt_nmv_anticipated_attributed_first_touch

, sum(case when (amt_nmv_anticipated_attributed_first_touch) = 0 or share_amt_nmv_anticipated_attributed_tracked = 0 
    then (amt_nmv_anticipated_attributed_last_touch) 
    else (amt_nmv_anticipated_attributed_last_touch)/share_amt_nmv_anticipated_attributed_tracked end)
 as amt_nmv_anticipated_attributed_last_touch--_extrapolated
--, sum(amt_nmv_anticipated_attributed_last_touch) as amt_nmv_anticipated_attributed_last_touch

, sum(case when (amt_nmv_anticipated_attributed_first_touch_stories) = 0 or share_amt_nmv_anticipated_attributed_tracked = 0 
    then (amt_nmv_anticipated_attributed_first_touch_stories) 
    else (amt_nmv_anticipated_attributed_first_touch_stories)/share_amt_nmv_anticipated_attributed_tracked end)
 as amt_nmv_anticipated_attributed_first_touch_stories--_extrapolated
--, sum(amt_nmv_anticipated_attributed_first_touch_stories) as amt_nmv_anticipated_attributed_first_touch_stories
--, sum(amt_nmv_anticipated_attributed_u_shape) as amt_nmv_anticipated_attributed_u_shape

, sum(case when (amt_nmv_before_return_attributed_first_touch) = 0 or share_amt_nmv_before_return_attributed_tracked = 0 
    then (amt_nmv_before_return_attributed_first_touch) 
    else (amt_nmv_before_return_attributed_first_touch)/share_amt_nmv_before_return_attributed_tracked end)
 as amt_nmv_before_return_attributed_first_touch--_extrapolated
--, sum(amt_nmv_before_return_attributed_first_touch) as amt_nmv_before_return_attributed_first_touch

, sum(case when (amt_nmv_before_return_attributed_last_touch) = 0 or share_amt_nmv_before_return_attributed_tracked = 0 
    then (amt_nmv_before_return_attributed_last_touch) 
    else (amt_nmv_before_return_attributed_last_touch)/share_amt_nmv_before_return_attributed_tracked end)
 as amt_nmv_before_return_attributed_last_touch--_extrapolated
--, sum(amt_nmv_before_return_attributed_last_touch) as amt_nmv_before_return_attributed_last_touch

, sum(case when (amt_nmv_before_return_attributed_first_touch_stories) = 0 or share_amt_nmv_before_return_attributed_tracked = 0 
    then (amt_nmv_before_return_attributed_first_touch_stories) 
    else (amt_nmv_before_return_attributed_first_touch_stories)/share_amt_nmv_before_return_attributed_tracked end)
 as amt_nmv_before_return_attributed_first_touch_stories--_extrapolated
--, sum(amt_nmv_before_return_attributed_first_touch_stories) as amt_nmv_before_return_attributed_first_touch_stories

--, sum(amt_nmv_before_return_attributed_u_shape) as amt_nmv_before_return_attributed_u_shape
, sum(case when (amt_pc_2_reported_anticipated_attributed_first_touch) = 0 or share_amt_pc_2_reported_anticipated_attributed_tracked = 0 
    then (amt_pc_2_reported_anticipated_attributed_first_touch) 
    else (amt_pc_2_reported_anticipated_attributed_first_touch)/share_amt_pc_2_reported_anticipated_attributed_tracked end)
 as amt_pc_2_reported_anticipated_attributed_first_touch--_extrapolated
--, sum(amt_pc_2_reported_anticipated_attributed_first_touch) as amt_pc_2_reported_anticipated_attributed_first_touch

, sum(case when (amt_pc_2_reported_anticipated_attributed_last_touch) = 0 or share_amt_pc_2_reported_anticipated_attributed_tracked = 0 
    then (amt_pc_2_reported_anticipated_attributed_last_touch) 
    else (amt_pc_2_reported_anticipated_attributed_last_touch)/share_amt_pc_2_reported_anticipated_attributed_tracked end)
 as amt_pc_2_reported_anticipated_attributed_last_touch--_extrapolated
--, sum(amt_pc_2_reported_anticipated_attributed_last_touch) as amt_pc_2_reported_anticipated_attributed_last_touch

, sum(case when (amt_pc_2_reported_anticipated_attributed_first_touch_stories) = 0 or share_amt_pc_2_reported_anticipated_attributed_tracked = 0 
    then (amt_pc_2_reported_anticipated_attributed_first_touch_stories) 
    else (amt_pc_2_reported_anticipated_attributed_first_touch_stories)/share_amt_pc_2_reported_anticipated_attributed_tracked end)
 as amt_pc_2_reported_anticipated_attributed_first_touch_stories--_extrapolated
--, sum(amt_pc_2_reported_anticipated_attributed_first_touch_stories) as amt_pc_2_reported_anticipated_attributed_first_touch_stories

--, sum(amt_pc_2_reported_anticipated_attributed_u_shape) as amt_pc_2_reported_anticipated_attributed_u_shape
--, sum(amt_pc_2_operative_anticipated_attributed_first_touch) as amt_pc_2_operative_anticipated_attributed_first_touch
--, sum(amt_pc_2_operative_anticipated_attributed_last_touch) as amt_pc_2_operative_anticipated_attributed_last_touch
--, sum(amt_pc_2_operative_anticipated_attributed_first_touch_stories) as amt_pc_2_operative_anticipated_attributed_first_touch_stories
--, sum(amt_pc_2_operative_anticipated_attributed_u_shape) as amt_pc_2_operative_anticipated_attributed_u_shape

, sum(case when (qty_items_sold_attributed_first_touch) = 0 or share_qty_items_sold_attributed_tracked = 0 
    then (qty_items_sold_attributed_first_touch) 
    else (qty_items_sold_attributed_first_touch)/share_qty_items_sold_attributed_tracked end)
 as qty_items_sold_attributed_first_touch--_extrapolated
--, sum(qty_items_sold_attributed_first_touch) as qty_items_sold_attributed_first_touch

, sum(case when (qty_items_sold_attributed_last_touch) = 0 or share_qty_items_sold_attributed_tracked = 0 
    then (qty_items_sold_attributed_last_touch) 
    else (qty_items_sold_attributed_last_touch)/share_qty_items_sold_attributed_tracked end)
 as qty_items_sold_attributed_last_touch--_extrapolated
--, sum(qty_items_sold_attributed_last_touch) as qty_items_sold_attributed_last_touch

, sum(case when (qty_items_sold_attributed_first_touch_stories) = 0 or share_qty_items_sold_attributed_tracked = 0 
    then (qty_items_sold_attributed_first_touch_stories) 
    else (qty_items_sold_attributed_first_touch_stories)/share_qty_items_sold_attributed_tracked end)
 as qty_items_sold_attributed_first_touch_stories--_extrapolated
--, sum(qty_items_sold_attributed_first_touch_stories) as qty_items_sold_attributed_first_touch_stories

--, sum(qty_items_sold_attributed_u_shape) as qty_items_sold_attributed_u_shape
, sum(case when (qty_items_sold_anticipated_attributed_first_touch) = 0 or share_qty_items_sold_anticipated_attributed_tracked = 0 
    then (qty_items_sold_anticipated_attributed_first_touch) 
    else (qty_items_sold_anticipated_attributed_first_touch)/share_qty_items_sold_anticipated_attributed_tracked end)
 as qty_items_sold_anticipated_attributed_first_touch--_extrapolated
--, sum(qty_items_sold_anticipated_attributed_first_touch) as qty_items_sold_anticipated_attributed_first_touch

, sum(case when (qty_items_sold_anticipated_attributed_last_touch) = 0 or share_qty_items_sold_anticipated_attributed_tracked = 0 
    then (qty_items_sold_anticipated_attributed_last_touch) 
    else (qty_items_sold_anticipated_attributed_last_touch)/share_qty_items_sold_anticipated_attributed_tracked end)
 as qty_items_sold_anticipated_attributed_last_touch--_extrapolated
--, sum(qty_items_sold_anticipated_attributed_last_touch) as qty_items_sold_anticipated_attributed_last_touch
--
, sum(case when (qty_items_sold_anticipated_attributed_first_touch_stories) = 0 or share_qty_items_sold_anticipated_attributed_tracked = 0 
    then (qty_items_sold_anticipated_attributed_first_touch_stories) 
    else (qty_items_sold_anticipated_attributed_first_touch_stories)/share_qty_items_sold_anticipated_attributed_tracked end)
 as qty_items_sold_anticipated_attributed_first_touch_stories--_extrapolated
--, sum(qty_items_sold_anticipated_attributed_first_touch_stories) as qty_items_sold_anticipated_attributed_first_touch_stories

--, sum(qty_items_sold_anticipated_attributed_u_shape) as qty_items_sold_anticipated_attributed_u_shape
, sum(case when (amt_discount_plus_voucher_attributed_first_touch) = 0 or share_amt_discount_plus_voucher_attributed_tracked = 0 
    then (amt_discount_plus_voucher_attributed_first_touch) 
    else (amt_discount_plus_voucher_attributed_first_touch)/share_amt_discount_plus_voucher_attributed_tracked end)
 as amt_discount_plus_voucher_attributed_first_touch--_extrapolated
--, sum(amt_discount_plus_voucher_attributed_first_touch) as amt_discount_plus_voucher_attributed_first_touch

, sum(case when (amt_discount_plus_voucher_attributed_last_touch) = 0 or share_amt_discount_plus_voucher_attributed_tracked = 0 
    then (amt_discount_plus_voucher_attributed_last_touch) 
    else (amt_discount_plus_voucher_attributed_last_touch)/share_amt_discount_plus_voucher_attributed_tracked end)
 as amt_discount_plus_voucher_attributed_last_touch--_extrapolated
--, sum(amt_discount_plus_voucher_attributed_last_touch) as amt_discount_plus_voucher_attributed_last_touch

, sum(case when (amt_discount_plus_voucher_attributed_first_touch_stories) = 0 or share_amt_discount_plus_voucher_attributed_tracked = 0 
    then (amt_discount_plus_voucher_attributed_first_touch_stories) 
    else (amt_discount_plus_voucher_attributed_first_touch_stories)/share_amt_discount_plus_voucher_attributed_tracked end)
 as amt_discount_plus_voucher_attributed_first_touch_stories--_extrapolated
--, sum(amt_discount_plus_voucher_attributed_first_touch_stories) as amt_discount_plus_voucher_attributed_first_touch_stories

--, sum(amt_discount_plus_voucher_attributed_u_shape) as amt_discount_plus_voucher_attributed_u_shape
, sum(case when (amt_nmv_at_rrp_attributed_first_touch) = 0 or share_amt_nmv_at_rrp_attributed_tracked = 0 
    then (amt_nmv_at_rrp_attributed_first_touch) 
    else (amt_nmv_at_rrp_attributed_first_touch)/share_amt_nmv_at_rrp_attributed_tracked end)
 as amt_nmv_at_rrp_attributed_first_touch--_extrapolated
--, sum(amt_nmv_at_rrp_attributed_first_touch) as amt_nmv_at_rrp_attributed_first_touch

, sum(case when (amt_nmv_at_rrp_attributed_last_touch) = 0 or share_amt_nmv_at_rrp_attributed_tracked = 0 
    then (amt_nmv_at_rrp_attributed_last_touch) 
    else (amt_nmv_at_rrp_attributed_last_touch)/share_amt_nmv_at_rrp_attributed_tracked end)
 as amt_nmv_at_rrp_attributed_last_touch--_extrapolated
--, sum(amt_nmv_at_rrp_attributed_last_touch) as amt_nmv_at_rrp_attributed_last_touch

, sum(case when (amt_nmv_at_rrp_attributed_first_touch_stories) = 0 or share_amt_nmv_at_rrp_attributed_tracked = 0 
    then (amt_nmv_at_rrp_attributed_first_touch_stories) 
    else (amt_nmv_at_rrp_attributed_first_touch_stories)/share_amt_nmv_at_rrp_attributed_tracked end)
 as amt_nmv_at_rrp_attributed_first_touch_stories--_extrapolated
--, sum(amt_nmv_at_rrp_attributed_first_touch_stories) as amt_nmv_at_rrp_attributed_first_touch_stories
--, sum(amt_nmv_at_rrp_attributed_u_shape) as amt_nmv_at_rrp_attributed_u_shape
, SUM(CASE WHEN (amt_nmv_after_discount_attributed_first_touch) = 0 OR share_amt_nmv_after_discount_attributed_tracked = 0 
    THEN (amt_nmv_after_discount_attributed_first_touch) 
    ELSE (amt_nmv_after_discount_attributed_first_touch) / share_amt_nmv_after_discount_attributed_tracked END)
    AS amt_nmv_after_discount_attributed_first_touch

, SUM(CASE WHEN (amt_nmv_after_discount_attributed_last_touch) = 0 OR share_amt_nmv_after_discount_attributed_tracked = 0 
    THEN (amt_nmv_after_discount_attributed_last_touch) 
    ELSE (amt_nmv_after_discount_attributed_last_touch) / share_amt_nmv_after_discount_attributed_tracked END)
    AS amt_nmv_after_discount_attributed_last_touch

, SUM(CASE WHEN (amt_nmv_after_discount_attributed_first_touch_stories) = 0 OR share_amt_nmv_after_discount_attributed_tracked = 0 
    THEN (amt_nmv_after_discount_attributed_first_touch_stories) 
    ELSE (amt_nmv_after_discount_attributed_first_touch_stories) / share_amt_nmv_after_discount_attributed_tracked END)
    AS amt_nmv_after_discount_attributed_first_touch_stories

from gb_assignment h
inner join
 {{ ref('fct_product_revenue_attribution') }} a
on h.user_id = a.ga_customer_id
and a.event_date>= h.start_date
left join 
{{ source('dat_demand_mrt', 'fct_customer_segmentation_snapshot') }} c
on a.hyb_customer_id = c.hyb_customer_id
and order_date between date(dbt_valid_from) and coalesce(date(dbt_valid_to), date'2199-12-31')
left join {{ ref('dim_onsite_user_club_id_pbi') }} d
on a.customer_club = d.customer_vip_level
left join {{ ref('dim_onsite_device_category_id_pbi') }} e
on a.order_device_category = e.device_category
left join  {{ ref('dim_onsite_device_category_id_pbi') }} f
on a.device_category = f.device_category
left join {{ ref('dim_onsite_application_country_id_pbi') }} g
on a.customer_country_code = g.application_country
left join 
extrapolation h
on a.order_date = h.order_date
and a.customer_country_code = h.customer_country_code
where a.order_date between date( {{ start_date }} ) and date( {{ end_date }} )
and with_attribution_touch
group by 2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30,
31,32,33,34,35,36,37,38,39,40,41,42,43,44,45,46,47,48,49