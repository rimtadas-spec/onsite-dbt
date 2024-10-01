{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","level1"],
	 on_schema_change='append_new_columns',
	 pre_hook=["set role role_onsite"],
	 full_refresh=false
    )
}}



with pdp_metrics as (
select 'ga4' as data_source
     , event_date
     , item_id
     , try(split(item_id,'__')[1]) as product_id
     , try(split(item_id,'__')[2]) as product_color_code
     , lower(application_environment) as application_environment
     , lower(app_country) as app_country
     , first_product_list
     , cast(sessions as bigint) as "sessions"
     , cast(qty_view_item as bigint) as qty_view_item
     , cast(qty_select_item as bigint) as qty_select_item
     , cast(qty_addtocart as bigint) as qty_addtocart
     , cast(qty_addtowishlist as bigint) as qty_addtowishlist
     , cast(qty_open_sizeselector as bigint) as qty_open_sizeselector
     , cast(qty_select_sizeselector as bigint) as qty_select_sizeselector
     , cast(qty_click_productimage as bigint) as qty_click_productimage
     , cast(qty_click_productimage_zoom as bigint) as qty_click_productimage_zoom
     , cast(qty_click_colour_selector as bigint) as qty_click_colour_selector
     , cast(qty_impressions as bigint) as qty_impressions
     , cast(sum_list_impression_position as double) as sum_list_impression_position
     , cast(sum_list_click_position as double) as sum_list_click_position
     , cast(qty_addtocart_pdp as bigint) as qty_addtocart_pdp
     , cast(qty_addtowishlist_pdp as bigint) as qty_addtowishlist_pdp
     , cast(qty_view_colour_selector as bigint) as qty_view_colour_selector
     , cast(qty_click_size_chart as bigint) as qty_click_size_chart
     , cast(qty_start_share_process as bigint) as qty_start_share_process
     , cast(qty_complete_share_process as bigint) as qty_complete_share_process
     , cast(qty_notify_me as bigint) as qty_notify_me
     , cast(qty_click_designer_name as bigint) as qty_click_designer_name
     , cast(qty_notify_me_pdp as bigint) as qty_notify_me_pdp
     , cast(qty_notify_me_wishlist as bigint) as qty_notify_me_wishlist
     , cast(qty_create_screenshot_pdp as bigint) as qty_create_screenshot_pdp
     , cast(qty_addtocart_pdp_button as bigint) as qty_addtocart_pdp_button
     , cast(qty_addtocart_pdp_product_image as bigint) as qty_addtocart_pdp_product_image
     , cast(qty_addtowishlist_pdp_button as bigint) as qty_addtowishlist_pdp_button
     , cast(qty_addtowishlist_pdp_product_image as bigint) as qty_addtowishlist_pdp_product_image
from {{ source('ga4_reporting', 'pdp_metrics') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
)


-- get the discountrates
, discountrates as (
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
where a.report_date >= date('2024-01-01')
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


select a.*
     , cast(dr.amt_rrp as double) as amt_rrp
     , cast(dr.amt_sales_price as double) as amt_sales_price
     , cast(dr.discount_rate as double) as discount_rate
from pdp_metrics a
left join discountrate_max dr
on a.event_date = dr.report_date
and a.product_id = dr.product_id
and a.product_color_code = dr.product_color_code
