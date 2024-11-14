{{
    config(
      materialized='incremental',
      unique_key='event_date',
      partition_by={'field': 'event_date','data_type': 'date'},
      cluster_by=["product_id"],
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","level1"],
	 on_schema_change='append_new_columns',
	 pre_hook=["set role role_onsite"],
	 full_refresh=false
    )
}}




-- get the discountrates
with discountrates as (
select a.report_date
     , a.product_id
     , p.product_color_code
     , p.product_variant_id
     , max(AMT_RRP) as amt_rrp
     , max(AMT_SALES_PRICE) as amt_sales_price
     , cast(max(AMT_RRP)-max(AMT_SALES_PRICE) as double)/cast(max(AMT_RRP) as double) as discount_rate
from {{ source('dat_core', 'fct_product_inventory_variant') }} a
left join {{ source('dat_core', 'dim_product_item') }} p 
on a.product_variant_id = p.product_variant_id
where a.report_date >= date('2023-11-01')
group by 1,2,3,4
)


-- get discountrates for cp
, discountrates_cp as (
select a.report_date
     , p.product_id
     , p.product_color_code
     , p.product_variant_id
     , max(RRP.AMT_ITEM_PRICE) as amt_rrp
     , max(PH.amt_item_price) as amt_sales_price
     , cast(max(RRP.AMT_ITEM_PRICE)-max(PH.amt_item_price) as double)/cast(max(RRP.AMT_ITEM_PRICE) as double) as discount_rate
from iceberg.dat_core.fct_cp_product_inventory_variant a
left join {{ source('dat_core', 'dim_product_item') }} p 
on a.product_variant_id = p.product_variant_id
left join {{ source('dat_core', 'fct_item_sales_price_history') }} ph 
on a.product_variant_id = ph.product_variant_id and a.report_date between ph.start_date and ph.end_date
left join {{ source('dat_core', 'fct_item_rrp_history') }} RRP 
on a.product_variant_id = RRP.product_variant_id and a.report_date between RRP.start_date and RRP.end_date
where a.report_date >= date('2023-11-01')
and a.is_online_available
group by 1,2,3,4
)


-- merge the inventory tables
, discountrates_merged as(
select dr.* from discountrates dr
union distinct
select cp.* from discountrates_cp cp
)


-- get the max discountrate per productid / colorcode / report date
-- this means that in case we have multiple discounts per productid and color code, we will pick the highest
, discountrate_max as (
select product_id
     , product_color_code
     , report_date
     , max(discount_rate) as discount_rate
     , max(amt_rrp) as amt_rrp
     , max(amt_sales_price) as amt_sales_price
from discountrates_merged
where discount_rate is not null
group by product_id, product_color_code, report_date
)


select a.event_date
     , try(split(a.item_id,'__')[1]) as product_id
     , try(split(a.item_id,'__')[2]) as product_color_code
     , lower(a.application_environment) as application_environment
     , lower(a.app_country) as app_country
     , a.first_product_list
     , cast(a.sessions as double) as "sessions"
     , cast(a.qty_view_item as double) as qty_view_item
     , cast(a.qty_select_item as double) as qty_select_item
     , cast(a.qty_addtocart as double) as qty_addtocart
     , cast(a.qty_addtowishlist as double) as qty_addtowishlist
     , cast(a.qty_open_sizeselector as double) as qty_open_sizeselector
     , cast(a.qty_select_sizeselector as double) as qty_select_sizeselector
     , cast(a.qty_click_productimage as double) as qty_click_productimage
     , cast(a.qty_click_productimage_zoom as double) as qty_click_productimage_zoom
     , cast(a.qty_click_colour_selector as double) as qty_click_colour_selector
     , cast(a.qty_impressions as double) as qty_impressions
     , cast(a.sum_list_impression_position as double) as sum_list_impression_position
     , cast(a.sum_list_click_position as double) as sum_list_click_position
     , cast(a.qty_addtocart_pdp as double) as qty_addtocart_pdp
     , cast(a.qty_addtowishlist_pdp as double) as qty_addtowishlist_pdp
     , cast(a.qty_view_colour_selector as double) as qty_view_colour_selector
     , cast(a.qty_click_size_chart as double) as qty_click_size_chart
     , cast(a.qty_start_share_process as double) as qty_start_share_process
     , cast(a.qty_complete_share_process as double) as qty_complete_share_process
     , cast(a.qty_notify_me as double) as qty_notify_me
     , cast(a.qty_click_designer_name as double) as qty_click_designer_name
     , cast(a.qty_notify_me_pdp as double) as qty_notify_me_pdp
     , cast(a.qty_notify_me_wishlist as double) as qty_notify_me_wishlist
     , cast(a.qty_create_screenshot_pdp as double) as qty_create_screenshot_pdp
     , cast(a.qty_addtocart_pdp_button as double) as qty_addtocart_pdp_button
     , cast(a.qty_addtocart_pdp_product_image as double) as qty_addtocart_pdp_product_image
     , cast(a.qty_addtowishlist_pdp_button as double) as qty_addtowishlist_pdp_button
     , cast(a.qty_addtowishlist_pdp_product_image as double) as qty_addtowishlist_pdp_product_image
     , cast(a.qty_view_sizeselector_tab as double) as qty_view_sizeselector_tab
     , cast(a.qty_click_sizeselector_tab as double) as qty_click_sizeselector_tab
     , cast(a.qty_click_sizeselector_tab_eu_size as double) as qty_click_sizeselector_tab_eu_size
     , cast(a.qty_click_sizeselector_tab_brand_size as double) as qty_click_sizeselector_tab_brand_size
     , cast(a.qty_view_product_information as double) as qty_view_product_information
     , cast(a.qty_click_fit_and_measurements as double) as qty_click_fit_and_measurements
     , cast(a.qty_click_materials_and_care as double) as qty_click_materials_and_care
     , cast(a.qty_copy_voucher_code_from_banner_pdp as double) as qty_copy_voucher_code_from_banner_pdp
     --
     , cast(dr.amt_rrp as double) as amt_rrp
     , cast(dr.amt_sales_price as double) as amt_sales_price
     , cast(dr.discount_rate as double) as discount_rate
     --
     , 'ga4' as ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ source('ga4_reporting', 'pdp_metrics') }} a
left join discountrate_max dr
on a.event_date = dr.report_date
and try(split(a.item_id,'__')[1]) = dr.product_id
and try(split(a.item_id,'__')[2]) = dr.product_color_code
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2023-11-23') and {{var("end_dt_1")}}
{% endif %}
--
