{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once"],
    )
}}


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id
     
     -- Item Views
     , cast(count(case when event_name = 'view_item' then event_timestamp_utc end) as double) as count_view_item

     -- Item A2C events
      -- A2C overall
     , cast(count(case when event_name = 'add_to_cart' then event_timestamp_utc end) as double) as count_addtocart

      -- A2C split per location
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as double) as count_addtocart_pdp
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_addtocart_wishlist
     , cast(count(case when event_name = 'add_to_cart' and page_screen = '/cart.htm' then event_timestamp_utc end) as double) as count_addtocart_cart

      -- PDP A2C split per click_type
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'button' then event_timestamp_utc end) as double) as count_addtocart_pdp_button
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'product image button' then event_timestamp_utc end) as double) as count_addtocart_pdp_product_image

     -- Item A2W events
      -- A2W overall
     , cast(count(case when event_name = 'add_to_wishlist' then event_timestamp_utc end) as double) as count_addtowishlist 

      -- A2W split per location
     , cast(count(case when event_name = 'add_to_wishlist' and page_screen in ('home', '/home.htm') then event_timestamp_utc end) as double) as count_addtowishlist_home

     , cast(count(case when event_name = 'add_to_wishlist' 
                       and page_screen in ('product detail', '/product.htm')
                       and not regexp_like(coalesce(item_list_name,'undefined'),'(?i)you might|your recently|^cart|similar|matching|favourite designer|standard designer|topseller') 
                  then event_timestamp_utc
             end) as double) as count_addtowishlist_pdp
             
     , cast(count(case when event_name = 'add_to_wishlist' 
                       and (regexp_like(page_screen,'product list') or page_screen in ('/new_category.htm', '/category.htm','/designer_shop_category.htm', '/search.htm')) 
                  then event_timestamp_utc
             end) as double) as count_addtowishlist_plp

     , cast(count(case when event_name = 'add_to_wishlist' 
                       and page_screen = '/cart.htm' then event_timestamp_utc 
             end) as double) as count_addtowishlist_cart

     , cast(count(case when event_name = 'add_to_wishlist' 
                       and (regexp_like(item_list_id,'product slider') or regexp_like(item_list_name,'you might also like|your recently viewed items|matching products|similar products|favourite designer|standard designer|topseller')) 
                  then event_timestamp_utc
             end) as double) as count_addtowishlist_slider

      -- PDP A2W split per click _type
     , cast(count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'button' then event_timestamp_utc end) as double) as count_addtowishlist_pdp_button
     , cast(count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'product image button' then event_timestamp_utc end) as double) as count_addtowishlist_pdp_product_image

     -- PDP size selector + size selector tab
     , cast(count(case when event_name = 'open_size_selector' then event_timestamp_utc end) as double) as count_open_sizeselector
     , cast(count(case when event_name = 'select_size_from_selector' then event_timestamp_utc end) as double) as count_select_sizeselector
     , cast(count(case when event_name = 'select_size_from_selector' and size_type = 'eu size' then event_timestamp_utc end) as double) as count_select_sizeselector_eu_size
     , cast(count(case when event_name = 'select_size_from_selector' and size_type = 'brand size' then event_timestamp_utc end) as double) as count_select_sizeselector_brand_size

     , cast(count(case when event_name = 'view_element' and element = 'size selector tab' then event_timestamp_utc end) as double) as count_view_sizeselector_tab
     , cast(count(case when event_name = 'click_element' and element = 'size selector tab' then event_timestamp_utc end) as double) as count_click_sizeselector_tab
         -- at some point the size tab data was in the size_type rather than the click_type, so below we adjust for that
     , cast(count(case when event_name = 'click_element' and element = 'size selector tab' and coalesce(click_type, size_type) = 'eu size' then event_timestamp_utc end) as double) as count_click_sizeselector_tab_eu_size
     , cast(count(case when event_name = 'click_element' and element = 'size selector tab' and coalesce(click_type, size_type) = 'brand size' then event_timestamp_utc end) as double) as count_click_sizeselector_tab_brand_size

     -- PDP size selector split by location
     , cast(count(case when event_name = 'open_size_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as double) as count_open_sizeselector_pdp
     , cast(count(case when event_name = 'open_size_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_open_sizeselector_wishlist
     , cast(count(case when event_name = 'open_size_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as double) as count_open_sizeselector_cart

     , cast(count(case when event_name = 'select_size_from_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as double) as count_select_sizeselector_pdp
     , cast(count(case when event_name = 'select_size_from_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_select_sizeselector_wishlist
     , cast(count(case when event_name = 'select_size_from_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as double) as count_select_sizeselector_cart

     -- PDP size chart
     , cast(count(case when event_name = 'click_size_chart' then event_timestamp_utc end) as double) as count_click_size_chart

     -- PDP product image
     , cast(count(case when event_name = 'click_product_image' then event_timestamp_utc end) as double) as count_click_productimage
     , cast(count(case when event_name = 'click_product_image_zoom' then event_timestamp_utc end) as double) as count_click_productimage_zoom

     -- PDP colour selector
     , cast(count(case when event_name = 'view_colour_selector' then event_timestamp_utc end) as double) as count_view_colour_selector
     , cast(count(case when event_name = 'click_colour_selector' then event_timestamp_utc end) as double) as count_click_colour_selector

     -- PDP share
     , cast(count(case when event_name = 'share' then event_timestamp_utc end) as double) as count_start_share_process
     , cast(count(case when event_name = 'share' and method is not null then event_timestamp_utc end) as double) as count_complete_share_process

     -- PDP screenshot - screenshots can also happen on the product zoom screen
     , cast(count(case when event_name = 'create_screenshot' and page_screen in ('product detail','product detail zoom', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as double) as count_create_screenshot_pdp

     -- PDP click designer name
     , cast(count(case when event_name = 'click_designer_name' then event_timestamp_utc end) as double) as count_click_designer_name

     -- Notify Me
       -- Notify Me overall
     , cast(count(case when event_name = 'click_notify_me' then event_timestamp_utc end) as double) as count_notify_me

       -- Notify Me split by location
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') then event_timestamp_utc end) as double) as count_notify_me_pdp
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_notify_me_wishlist

       -- PDP Notify Me split by click type
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') and click_type = 'button' then event_timestamp_utc end) as double) as count_notify_me_pdp_button
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') and click_type = 'product image button' then event_timestamp_utc end) as double) as count_notify_me_pdp_product_image
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') and click_type = 'link' then event_timestamp_utc end) as double) as count_notify_me_pdp_link

       -- Wishlist Notify Me split by click type
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') and click_type = 'button' then event_timestamp_utc end) as double) as count_notify_me_wishlist_button
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') and click_type = 'link' then event_timestamp_utc end) as double) as count_notify_me_wishlist_link

     -- PDP product details
     , cast(count(case when event_name = 'view_element' and element = 'product information' then event_timestamp_utc end) as double) as count_view_product_information
     , cast(count(case when event_name = 'view_element' and element = 'fit and measurements' then event_timestamp_utc end) as double) as count_view_fit_and_measurements
     , cast(count(case when event_name = 'view_element' and element = 'materials and care' then event_timestamp_utc end) as double) as count_view_materials_and_care

     , cast(count(case when event_name = 'click_element' and element = 'product information' and click_type = 'collapse' then event_timestamp_utc end) as double) as count_collapse_product_information
     , cast(count(case when event_name = 'click_element' and element = 'fit and measurements' and click_type = 'collapse' then event_timestamp_utc end) as double) as count_collapse_fit_and_measurements
     , cast(count(case when event_name = 'click_element' and element = 'materials and care' and click_type = 'collapse' then event_timestamp_utc end) as double) as count_collapse_materials_and_care

     , cast(count(case when event_name = 'click_element' and element = 'product information' and click_type = 'expand' then event_timestamp_utc end) as double) as count_expand_product_information
     , cast(count(case when event_name = 'click_element' and element = 'fit and measurements' and click_type = 'expand' then event_timestamp_utc end) as double) as count_expand_fit_and_measurements
     , cast(count(case when event_name = 'click_element' and element = 'materials and care' and click_type = 'expand' then event_timestamp_utc end) as double) as count_expand_materials_and_care

     -- PDP voucher banner copy code
     , cast(count(case when event_name = 'click_element' and element = 'voucher_banner' then event_timestamp_utc end) as double) as count_copy_voucher_code_from_banner_pdp

     -- Purchases
     , cast(count(case when event_name = 'purchase' then event_timestamp_utc end) as double) as count_purchase

from {{ ref('ga_events') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-03-01') and {{var("end_dt_1")}}
{% endif %}
--
and item_id is not null
and session_id is not null
and event_name in (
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
                   'create_screenshot',
                   'purchase'
                  )
group by 1,2,3,4,5,6