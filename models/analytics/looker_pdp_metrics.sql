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
--bigquery.ga4_reporting.pdp_metrics
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--