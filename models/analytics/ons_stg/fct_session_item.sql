{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level3"],
    )
}}




-- extract and aggredate other item engagement data
with item_engagement as (
select distinct
       event_date
     , session_id
     , session_id_adj
     , item_id

     -- Item Clicks
     , count(case when event_name = 'select_item' then event_timestamp_utc end) as count_item_clicks
     
     -- calculate impressions with and active filter
     -- ignore null, undefined, [object object], and JUST friendly_category active filter values
     -- to simplify the logic, replace the non-word caracters (including staces) in the active_filter string -> price: 1, designer: 7, materials: 3, patterns: 1 == price,designer,materials,patterns / friendly_category: 8 == friendly_category
     , count(case when event_name = 'select_item' and active_filter is not null and not regexp_like(trim(regexp_replace(active_filter,'\W+\d+| ','')), '^\[object|undefined|^friendly_category$') then event_timestamp_utc end) as count_item_clicks_w_filter
     
     , count(case when event_name = 'select_item' and regexp_like(active_filter,'size') then event_timestamp_utc end) as count_item_clicks_w_size_filter
     , count(case when event_name = 'select_item' and regexp_like(active_filter,'price') then event_timestamp_utc end) as count_item_clicks_w_price_filter
     
     -- Item Views
     , count(case when event_name = 'view_item' then event_timestamp_utc end) as count_view_item

     -- Item A2* events - overall
     , count(case when event_name = 'add_to_cart' then event_timestamp_utc end) as count_addtocart
     , count(case when event_name = 'add_to_wishlist' then event_timestamp_utc end) as count_addtowishlist 

     -- PDP size selector + size selector tab
     , count(case when event_name = 'open_size_selector' then event_timestamp_utc end) as count_open_sizeselector
     , count(case when event_name = 'select_size_from_selector' then event_timestamp_utc end) as count_select_sizeselector
        --
     , count(case when event_name = 'view_element' and element = 'size selector tab' then event_timestamp_utc end) as count_view_sizeselector_tab
     , count(case when event_name = 'click_element' and element = 'size selector tab' then event_timestamp_utc end) as count_click_sizeselector_tab
     , count(case when event_name = 'click_element' and element = 'size selector tab' and click_type = 'eu size' then event_timestamp_utc end) as count_click_sizeselector_tab_eu_size
     , count(case when event_name = 'click_element' and element = 'size selector tab' and click_type = 'brand size' then event_timestamp_utc end) as count_click_sizeselector_tab_brand_size

     -- PDP size selector split by location
     , count(case when event_name = 'open_size_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as count_open_sizeselector_pdp
     , count(case when event_name = 'open_size_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_open_sizeselector_wishlist
     , count(case when event_name = 'open_size_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_open_sizeselector_cart
        --
     , count(case when event_name = 'select_size_from_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as count_select_sizeselector_pdp
     , count(case when event_name = 'select_size_from_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_select_sizeselector_wishlist
     , count(case when event_name = 'select_size_from_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_select_sizeselector_cart


     -- PDP product image
     , count(case when event_name = 'click_product_image' then event_timestamp_utc end) as count_click_productimage
     , count(case when event_name = 'click_product_image_zoom' then event_timestamp_utc end) as count_click_productimage_zoom

     -- PDP colour selector
     , count(case when event_name = 'view_colour_selector' then event_timestamp_utc end) as count_view_colour_selector
     , count(case when event_name = 'click_colour_selector' then event_timestamp_utc end) as count_click_colour_selector

     -- A2C split per location
     , count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as count_addtocart_pdp
     , count(case when event_name = 'add_to_cart' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_addtocart_wishlist
     , count(case when event_name = 'add_to_cart' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_addtocart_cart

     -- A2W split per location
     , count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') then event_timestamp_utc end) as count_addtowishlist_pdp
     , count(case when event_name = 'add_to_wishlist' and (regexp_like(page_screen,'product list') or page_screen in ('/new_category.htm', '/category.htm','/designer_shop_category.htm', '/search.htm')) 
                  then event_timestamp_utc
             end) as count_addtowishlist_plp
     , count(case when event_name = 'add_to_wishlist' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_addtowishlist_cart

     -- PDP size chart
     , count(case when event_name = 'click_size_chart' then event_timestamp_utc end) as count_click_size_chart

     -- PDP share
     , count(case when event_name = 'share' then event_timestamp_utc end) as count_start_share_process
     , count(case when event_name = 'share' and method is not null then event_timestamp_utc end) as count_complete_share_process

     -- PDP click designer name
     , count(case when event_name = 'click_designer_name' then event_timestamp_utc end) as count_click_designer_name

     -- Notify Me
     , count(case when event_name = 'click_notify_me' then event_timestamp_utc end) as count_notify_me
     , count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') then event_timestamp_utc end) as count_notify_me_pdp
     , count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_notify_me_wishlist

     -- PDP screenshot - screenshots can also happen on the product zoom screen
     , count(case when event_name = 'create_screenshot' and page_screen in ('product detail','product detail zoom', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as count_create_screenshot_pdp

     -- PDP A2C and A2W split per click_type 
     , count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'button' then event_timestamp_utc end) as count_addtocart_pdp_button
     , count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'product image button' then event_timestamp_utc end) as count_addtocart_pdp_product_image
        --
     , count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'button' then event_timestamp_utc end) as count_addtowishlist_pdp_button
     , count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'product image button' then event_timestamp_utc end) as count_addtowishlist_pdp_product_image

     -- PDP product details
     , count(case when event_name = 'view_element' and element = 'product information' then event_timestamp_utc end) as count_view_product_information
     , count(case when event_name = 'click_element' and element = 'fit and measurements' then event_timestamp_utc end) as count_click_fit_and_measurements
     , count(case when event_name = 'click_element' and element = 'materials and care' then event_timestamp_utc end) as count_click_materials_and_care

     -- PDP voucher banner copy code
     , count(case when event_name = 'click_element' and element = 'voucher_banner' then event_timestamp_utc end) as count_copy_voucher_code_from_banner_pdp

from {{ ref('ga_events') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
and item_id is not null
and event_name in (
                   'select_item',
                   'view_item', 
                   'add_to_cart',
                   'add_to_wishlist',
                   'open_size_selector',
                   'select_size_from_selector',
                   'view_element',
                   'click_element',
                   'click_product_image',
                   'click_product_image_zoom',
                   'view_colour_selector',
                   'click_colour_selector',
                   'click_size_chart',
                   'share',
                   'click_designer_name',
                   'click_notify_me',
                   'create_screenshot'
                  )
group by 1,2,3,4
)


-- merge all aggregation data together
select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , event_date
     , session_id
     , session_id_adj
     , item_id
     , regexp_extract(item_id,'^\d+') as product_id
     , regexp_extract(item_id,'\d+$') as product_color_code
     --
     , cast(count_item_clicks as double) as count_item_clicks
     , cast(count_item_clicks_w_filter as double) as count_item_clicks_w_filter
     , cast(count_item_clicks_w_size_filter as double) as count_item_clicks_w_size_filter
     , cast(count_item_clicks_w_price_filter as double) as count_item_clicks_w_price_filter
     , cast(count_view_item as double) as count_view_item
     , cast(count_addtocart as double) as count_addtocart
     , cast(count_addtowishlist as double) as count_addtowishlist 
     , cast(count_open_sizeselector as double) as count_open_sizeselector
     , cast(count_select_sizeselector as double) as count_select_sizeselector
     , cast(count_view_sizeselector_tab as double) as count_view_sizeselector_tab
     , cast(count_click_sizeselector_tab as double) as count_click_sizeselector_tab
     , cast(count_click_sizeselector_tab_eu_size as double) as count_click_sizeselector_tab_eu_size
     , cast(count_click_sizeselector_tab_brand_size as double) as count_click_sizeselector_tab_brand_size
     , cast(count_open_sizeselector_pdp as double) as count_open_sizeselector_pdp
     , cast(count_open_sizeselector_wishlist as double) as count_open_sizeselector_wishlist
     , cast(count_open_sizeselector_cart as double) as count_open_sizeselector_cart
     , cast(count_select_sizeselector_pdp as double) as count_select_sizeselector_pdp
     , cast(count_select_sizeselector_wishlist as double) as count_select_sizeselector_wishlist
     , cast(count_select_sizeselector_cart as double) as count_select_sizeselector_cart
     , cast(count_click_productimage as double) as count_click_productimage
     , cast(count_click_productimage_zoom as double) as count_click_productimage_zoom
     , cast(count_view_colour_selector as double) as count_view_colour_selector
     , cast(count_click_colour_selector as double) as count_click_colour_selector
     , cast(count_addtocart_pdp as double) as count_addtocart_pdp
     , cast(count_addtocart_wishlist as double) as count_addtocart_wishlist
     , cast(count_addtocart_cart as double) as count_addtocart_cart
     , cast(count_addtowishlist_pdp as double) as count_addtowishlist_pdp
     , cast(count_addtowishlist_plp as double) as count_addtowishlist_plp
     , cast(count_addtowishlist_cart as double) as count_addtowishlist_cart
     , cast(count_click_size_chart as double) as count_click_size_chart
     , cast(count_start_share_process as double) as count_start_share_process
     , cast(count_complete_share_process as double) as count_complete_share_process
     , cast(count_click_designer_name as double) as count_click_designer_name
     , cast(count_notify_me as double) as count_notify_me
     , cast(count_notify_me_pdp as double) as count_notify_me_pdp
     , cast(count_notify_me_wishlist as double) as count_notify_me_wishlist
     , cast(count_create_screenshot_pdp as double) as count_create_screenshot_pdp
     , cast(count_addtocart_pdp_button as double) as count_addtocart_pdp_button
     , cast(count_addtocart_pdp_product_image as double) as count_addtocart_pdp_product_image
     , cast(count_addtowishlist_pdp_button as double) as count_addtowishlist_pdp_button
     , cast(count_addtowishlist_pdp_product_image as double) as count_addtowishlist_pdp_product_image
     , cast(count_view_product_information as double) as count_view_product_information
     , cast(count_click_fit_and_measurements as double) as count_click_fit_and_measurements
     , cast(count_click_materials_and_care as double) as count_click_materials_and_care
     , cast(count_copy_voucher_code_from_banner_pdp as double) as count_copy_voucher_code_from_banner_pdp
from item_engagement