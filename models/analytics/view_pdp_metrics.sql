{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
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
     , date(p.online_date) as online_date
     , max(AMT_RRP) as amt_rrp
     , max(AMT_SALES_PRICE) as amt_sales_price
     , cast(max(AMT_RRP)-max(AMT_SALES_PRICE) as double)/cast(max(AMT_RRP) as double) as discount_rate
from {{ source('dat_core', 'fct_product_inventory_variant') }} a
left join {{ source('dat_core', 'dim_product_item') }} p 
on a.product_variant_id = p.product_variant_id
-- where a.report_date >= date('2023-11-01')
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.report_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.report_date between date('2023-11-23') and {{var("end_dt_1")}}
{% endif %}
group by 1,2,3,4,5
)


-- get discountrates for cp
, discountrates_cp as (
select a.report_date
     , p.product_id
     , p.product_color_code
     , p.product_variant_id
     , date(p.online_date) as online_date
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
-- where a.report_date >= date('2023-11-01')
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.report_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.report_date between date('2023-11-23') and {{var("end_dt_1")}}
{% endif %}
--
and a.is_online_available
group by 1,2,3,4,5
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
     , a.product_id
     , a.product_color_code
     , a.application_environment
     , a.app_country
     , a.first_product_list
     , a."sessions"
     , a.qty_view_item
     , a.qty_select_item
     , a.qty_addtocart
     , a.qty_addtowishlist
     , a.qty_open_sizeselector
     , a.qty_select_sizeselector
     , a.qty_click_productimage
     , a.qty_click_productimage_zoom
     , a.qty_click_colour_selector
     , a.qty_impressions
     , a.sum_list_impression_position
     , a.sum_list_click_position
     , a.qty_addtocart_pdp
     , a.qty_addtowishlist_pdp
     , a.qty_view_colour_selector
     , a.qty_click_size_chart
     , a.qty_start_share_process
     , a.qty_complete_share_process
     , a.qty_notify_me
     , a.qty_click_designer_name
     , a.qty_notify_me_pdp
     , a.qty_notify_me_wishlist
     , a.qty_create_screenshot_pdp
     , a.qty_addtocart_pdp_button
     , a.qty_addtocart_pdp_product_image
     , a.qty_addtowishlist_pdp_button
     , a.qty_addtowishlist_pdp_product_image
     , a.qty_view_sizeselector_tab
     , a.qty_click_sizeselector_tab
     , a.qty_click_sizeselector_tab_eu_size
     , a.qty_click_sizeselector_tab_brand_size
     , a.qty_view_product_information
     , a.qty_click_fit_and_measurements
     , a.qty_click_materials_and_care
     , a.qty_copy_voucher_code_from_banner_pdp
     --
     , cast(dr.amt_rrp as double) as amt_rrp
     , cast(dr.amt_sales_price as double) as amt_sales_price
     , cast(dr.discount_rate as double) as discount_rate
     --
     , a.ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ ref('fct_pdp_metrics') }} a
left join 
     discountrate_max dr
on a.event_date = dr.report_date
and a.product_id = dr.product_id
and a.product_color_code = dr.product_color_code
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2023-11-23') and {{var("end_dt_1")}}
{% endif %}
--
