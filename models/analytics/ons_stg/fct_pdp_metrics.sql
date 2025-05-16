{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level0","bq1"],
    )
}}


select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , item_id
     , try(split(item_id,'__')[1])as product_id
     , try(split(item_id,'__')[2]) as product_color_code
     , lower(application_environment) as application_environment
     , lower(app_country) as app_country
     , first_product_list
     , cast(sessions as double) as "sessions"
     , cast(qty_view_item as double) as qty_view_item
     , cast(qty_select_item as double) as qty_select_item
     , cast(qty_addtocart as double) as qty_addtocart
     , cast(qty_addtowishlist as double) as qty_addtowishlist
     , cast(qty_open_sizeselector as double) as qty_open_sizeselector
     , cast(qty_select_sizeselector as double) as qty_select_sizeselector
     , cast(qty_click_productimage as double) as qty_click_productimage
     , cast(qty_click_productimage_zoom as double) as qty_click_productimage_zoom
     , cast(qty_click_colour_selector as double) as qty_click_colour_selector
     , cast(qty_impressions as double) as qty_impressions
     , cast(sum_list_impression_position as double) as sum_list_impression_position
     , cast(sum_list_click_position as double) as sum_list_click_position
     , cast(qty_addtocart_pdp as double) as qty_addtocart_pdp
     , cast(qty_addtowishlist_pdp as double) as qty_addtowishlist_pdp
     , cast(qty_view_colour_selector as double) as qty_view_colour_selector
     , cast(qty_click_size_chart as double) as qty_click_size_chart
     , cast(qty_start_share_process as double) as qty_start_share_process
     , cast(qty_complete_share_process as double) as qty_complete_share_process
     , cast(qty_notify_me as double) as qty_notify_me
     , cast(qty_click_designer_name as double) as qty_click_designer_name
     , cast(qty_notify_me_pdp as double) as qty_notify_me_pdp
     , cast(qty_notify_me_wishlist as double) as qty_notify_me_wishlist
     , cast(qty_create_screenshot_pdp as double) as qty_create_screenshot_pdp
     , cast(qty_addtocart_pdp_button as double) as qty_addtocart_pdp_button
     , cast(qty_addtocart_pdp_product_image as double) as qty_addtocart_pdp_product_image
     , cast(qty_addtowishlist_pdp_button as double) as qty_addtowishlist_pdp_button
     , cast(qty_addtowishlist_pdp_product_image as double) as qty_addtowishlist_pdp_product_image
     , cast(qty_view_sizeselector_tab as double) as qty_view_sizeselector_tab
     , cast(qty_click_sizeselector_tab as double) as qty_click_sizeselector_tab
     , cast(qty_click_sizeselector_tab_eu_size as double) as qty_click_sizeselector_tab_eu_size
     , cast(qty_click_sizeselector_tab_brand_size as double) as qty_click_sizeselector_tab_brand_size
     , cast(qty_view_product_information as double) as qty_view_product_information
     , cast(qty_click_fit_and_measurements as double) as qty_click_fit_and_measurements
     , cast(qty_click_materials_and_care as double) as qty_click_materials_and_care
     , cast(qty_copy_voucher_code_from_banner_pdp as double) as qty_copy_voucher_code_from_banner_pdp
from {{ source('ga4_reporting', 'pdp_metrics') }}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2023-11-23') and {{var("end_dt_1")}}
{% endif %}
--