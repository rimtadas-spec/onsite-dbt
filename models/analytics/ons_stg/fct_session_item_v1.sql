{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level3"],
    )
}}




-- extract and aggregate impression product data
with view_item_list as (
select distinct
       event_date
     , session_id
     , session_id_adj
    --  , user_id
     , item_id
     , cast(count(event_timestamp_utc) as double) as count_item_impressions
     --
     -- calculate impressions with and active filter
     -- ignore null, undefined, [object object], and JUST friendly_category active filter values
     -- to simplify the logic, replace the non-word caracters (including staces) in the active_filter string -> price: 1, designer: 7, materials: 3, patterns: 1 == price,designer,materials,patterns / friendly_category: 8 == friendly_category
    --  , cast(count(case when active_filter is not null and not regexp_like(trim(regexp_replace(active_filter,'\W+\d+| ','')), '^\[object|undefined|^friendly_category$') then event_timestamp_utc end) as double) as count_item_impressions_w_filter
     , cast(count(case when active_filter_flag = true then event_timestamp_utc end) as double) as count_item_impressions_w_filter
     --
     , cast(count(case when active_filter like '%size%' then event_timestamp_utc end) as double) as count_item_impressions_w_size_filter
     , cast(count(case when active_filter like '%price%' then event_timestamp_utc end) as double) as count_item_impressions_w_price_filter
from {{ ref('ga_events_view_item_list_index') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-11-11') and {{var("end_dt_1")}}
{% endif %}
--
and item_id is not null
group by 1,2,3,4--,5
)


-- extract and aggregate item click data
, select_item as (
select distinct
       event_date
     , session_id
     , session_id_adj
    --  , user_id
     , item_id
     , cast(count(event_timestamp_utc) as double) as count_item_clicks
     --
     -- calculate impressions with and active filter
     -- ignore null, undefined, [object object], and JUST friendly_category active filter values
     -- to simplify the logic, replace the non-word caracters (including staces) in the active_filter string -> price: 1, designer: 7, materials: 3, patterns: 1 == price,designer,materials,patterns / friendly_category: 8 == friendly_category
    --  , cast(count(case when active_filter is not null and not regexp_like(trim(regexp_replace(active_filter,'\W+\d+| ','')), '^\[object|undefined|^friendly_category$') then event_timestamp_utc end) as double) as count_item_clicks_w_filter
     , cast(count(case when active_filter_flag = true then event_timestamp_utc end) as double) as count_item_clicks_w_filter
     --
     , cast(count(case when active_filter like '%size%' then event_timestamp_utc end) as double) as count_item_clicks_w_size_filter
     , cast(count(case when active_filter like '%price%' then event_timestamp_utc end) as double) as count_item_clicks_w_price_filter
from {{ ref('ga_events_select_item') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-11-11') and {{var("end_dt_1")}}
{% endif %}
--
and item_id is not null
group by 1,2,3,4--,5
)


-- extract and aggredate other item engagement data
, other_engagement as (
select distinct
       event_date
     , session_id
     , session_id_adj
    --  , user_id
     , item_id
     --
     , cast(count(case when event_name = 'view_item' then event_timestamp_utc end) as double) as count_view_item
     , cast(count(case when event_name = 'add_to_cart' then event_timestamp_utc end) as double) as count_addtocart
     , cast(count(case when event_name = 'add_to_wishlist' then event_timestamp_utc end) as double) as count_addtowishlist 

     -- PDP size selector + size selector tab
     , cast(count(case when event_name = 'open_size_selector' then event_timestamp_utc end) as double) as count_open_sizeselector
     , cast(count(case when event_name = 'select_size_from_selector' then event_timestamp_utc end) as double) as count_select_sizeselector
        --
     , cast(count(case when event_name = 'view_element' and element = 'size selector tab' then event_timestamp_utc end) as double) as count_view_sizeselector_tab
     , cast(count(case when event_name = 'click_element' and element = 'size selector tab' then event_timestamp_utc end) as double) as count_click_sizeselector_tab
     , cast(count(case when event_name = 'click_element' and element = 'size selector tab' and click_type = 'eu size' then event_timestamp_utc end) as double) as count_click_sizeselector_tab_eu_size
     , cast(count(case when event_name = 'click_element' and element = 'size selector tab' and click_type = 'brand size' then event_timestamp_utc end) as double) as count_click_sizeselector_tab_brand_size

     -- PDP size selector split by location
     , cast(count(case when event_name = 'open_size_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as double) as count_open_sizeselector_pdp
     , cast(count(case when event_name = 'open_size_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_open_sizeselector_wishlist
     , cast(count(case when event_name = 'open_size_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as double) as count_open_sizeselector_cart
        --
     , cast(count(case when event_name = 'select_size_from_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as double) as count_select_sizeselector_pdp
     , cast(count(case when event_name = 'select_size_from_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_select_sizeselector_wishlist
     , cast(count(case when event_name = 'select_size_from_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as double) as count_select_sizeselector_cart

     -- PDP product image
     , cast(count(case when event_name = 'click_product_image' then event_timestamp_utc end) as double) as count_click_productimage
     , cast(count(case when event_name = 'click_product_image_zoom' then event_timestamp_utc end) as double) as count_click_productimage_zoom

     -- PDP colour selector
     , cast(count(case when event_name = 'view_colour_selector' then event_timestamp_utc end) as double) as count_view_colour_selector
     , cast(count(case when event_name = 'click_colour_selector' then event_timestamp_utc end) as double) as count_click_colour_selector

     -- A2C split per location
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as double) as count_addtocart_pdp
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_addtocart_wishlist
     , cast(count(case when event_name = 'add_to_cart' and page_screen = '/cart.htm' then event_timestamp_utc end) as double) as count_addtocart_cart

     -- A2W split per location
     , cast(count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') then event_timestamp_utc end) as double) as count_addtowishlist_pdp
     , cast(count(case when event_name = 'add_to_wishlist' and (page_screen like '%product list' or page_screen in ('/new_category.htm', '/category.htm','/designer_shop_category.htm', '/search.htm')) 
                       then event_timestamp_utc
                  end) as double) as count_addtowishlist_plp
     , cast(count(case when event_name = 'add_to_wishlist' and page_screen = '/cart.htm' then event_timestamp_utc end) as double) as count_addtowishlist_cart

     -- PDP size chart
     , cast(count(case when event_name = 'click_size_chart' then event_timestamp_utc end) as double) as count_click_size_chart

     -- PDP share
     , cast(count(case when event_name = 'share' then event_timestamp_utc end) as double) as count_start_share_process
     , cast(count(case when event_name = 'share' and method is not null then event_timestamp_utc end) as double) as count_complete_share_process

     -- PDP click designer name
     , cast(count(case when event_name = 'click_designer_name' then event_timestamp_utc end) as double) as count_click_designer_name

     -- Notify Me
     , cast(count(case when event_name = 'click_notify_me' then event_timestamp_utc end) as double) as count_notify_me
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') then event_timestamp_utc end) as double) as count_notify_me_pdp
     , cast(count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as double) as count_notify_me_wishlist

     -- PDP screenshot - screenshots can also happen on the product zoom screen
     , cast(count(case when event_name = 'create_screenshot' and page_screen in ('product detail','product detail zoom', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as double) as count_create_screenshot_pdp

     -- PDP A2C and A2W split per click_type 
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'button' then event_timestamp_utc end) as double) as count_addtocart_pdp_button
     , cast(count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'product image button' then event_timestamp_utc end) as double) as count_addtocart_pdp_product_image
        --
     , cast(count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'button' then event_timestamp_utc end) as double) as count_addtowishlist_pdp_button
     , cast(count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'product image button' then event_timestamp_utc end) as double) as count_addtowishlist_pdp_product_image

     -- PDP product details
     , cast(count(case when event_name = 'view_element' and element = 'product information' then event_timestamp_utc end) as double) as count_view_product_information
     , cast(count(case when event_name = 'click_element' and element = 'fit and measurements' then event_timestamp_utc end) as double) as count_click_fit_and_measurements
     , cast(count(case when event_name = 'click_element' and element = 'materials and care' then event_timestamp_utc end) as double) as count_click_materials_and_care

     -- PDP voucher banner copy code
     , cast(count(case when event_name = 'click_element' and element = 'voucher_banner' then event_timestamp_utc end) as double) as count_copy_voucher_code_from_banner_pdp

from {{ ref('ga_events') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-11-11') and {{var("end_dt_1")}}
{% endif %}
--
and item_id is not null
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
                   'create_screenshot'
                  )
group by 1,2,3,4--,5
)


-- create item_base data
, item_base as (
-- select distinct event_date, session_id, session_id_adj, user_id, item_id from view_item_list
-- union distinct
-- select distinct event_date, session_id, session_id_adj, user_id, item_id from select_item
-- union distinct
-- select distinct event_date, session_id, session_id_adj, user_id, item_id from other_engagement

select coalesce(a.event_date, b.event_date, c.event_date) as event_date
     , coalesce(a.session_id, b.session_id, c.session_id) as session_id
     , coalesce(a.session_id_adj, b.session_id_adj, c.session_id_adj) as session_id_adj
    --  , coalesce(a.user_id, b.user_id, c.user_id) as user_id
     , coalesce(a.item_id, b.item_id, c.item_id) as item_id 
from view_item_list a
full outer join
     select_item b
on a.event_date = b.event_date and a.session_id = b.session_id and a.session_id_adj = b.session_id_adj /*and a.user_id = b.user_id*/ and a.item_id = b.item_id
full outer join
     other_engagement c
on a.event_date = c.event_date and a.session_id = c.session_id and a.session_id_adj = c.session_id_adj /*and a.user_id = c.user_id*/ and a.item_id = c.item_id

)





-- merge all aggregation data together
select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.event_date
     , a.session_id
     , a.session_id_adj
    --  , a.user_id
     , a.item_id
     , regexp_extract(a.item_id,'^\d+') as product_id
     , regexp_extract(a.item_id,'\d+$') as product_color_code
     --
     , i.count_item_impressions
     , i.count_item_impressions_w_filter
     , i.count_item_impressions_w_size_filter
     , i.count_item_impressions_w_price_filter
     , c.count_item_clicks
     , c.count_item_clicks_w_filter
     , c.count_item_clicks_w_size_filter
     , c.count_item_clicks_w_price_filter
     , e.count_view_item
     , e.count_addtocart
     , e.count_addtowishlist
     , e.count_open_sizeselector
     , e.count_select_sizeselector
     , e.count_view_sizeselector_tab
     , e.count_click_sizeselector_tab
     , e.count_click_sizeselector_tab_eu_size
     , e.count_click_sizeselector_tab_brand_size
     , e.count_open_sizeselector_pdp
     , e.count_open_sizeselector_wishlist
     , e.count_open_sizeselector_cart
     , e.count_select_sizeselector_pdp
     , e.count_select_sizeselector_wishlist
     , e.count_select_sizeselector_cart
     , e.count_click_productimage
     , e.count_click_productimage_zoom
     , e.count_view_colour_selector
     , e.count_click_colour_selector
     , e.count_addtocart_pdp
     , e.count_addtocart_wishlist
     , e.count_addtocart_cart
     , e.count_addtowishlist_pdp
     , e.count_addtowishlist_plp
     , e.count_addtowishlist_cart
     , e.count_click_size_chart
     , e.count_start_share_process
     , e.count_complete_share_process
     , e.count_click_designer_name
     , e.count_notify_me
     , e.count_notify_me_pdp
     , e.count_notify_me_wishlist
     , e.count_create_screenshot_pdp
     , e.count_addtocart_pdp_button
     , e.count_addtocart_pdp_product_image
     , e.count_addtowishlist_pdp_button
     , e.count_addtowishlist_pdp_product_image
     , e.count_view_product_information
     , e.count_click_fit_and_measurements
     , e.count_click_materials_and_care
     , e.count_copy_voucher_code_from_banner_pdp
from item_base a
left join view_item_list i   on a.event_date = i.event_date and a.session_id = i.session_id /*and a.user_id = i.user_id*/ and a.item_id = i.item_id
left join select_item c      on a.event_date = c.event_date and a.session_id = c.session_id /*and a.user_id = c.user_id*/ and a.item_id = c.item_id
left join other_engagement e on a.event_date = e.event_date and a.session_id = e.session_id /*and a.user_id = e.user_id*/ and a.item_id = e.item_id