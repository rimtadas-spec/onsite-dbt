{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level3"],
    )
}}



-- extract and aggregate impression product data
-- aggregate per date, session, prduct and position
-- then aggregate again but drop the position - this allows us to calculate the weights for the avg position calculations
with view_item_list as (
select distinct
       event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id
     
     , max(first_item_impression_timestamp_utc) as first_item_impression_timestamp_utc
     , max(first_item_impression_list) as first_item_impression_list
     , max(first_item_impression_list_1) as first_item_impression_list_1
     , max(first_item_impression_list_2) as first_item_impression_list_2
     , max(first_item_impression_list_3) as first_item_impression_list_3
     
     , max(first_item_impression_story_timestamp_utc) as first_item_impression_story_timestamp_utc
     , max(first_item_impression_story_id) as first_item_impression_story_id

     , sum(count_item_impressions) as count_item_impressions

     -- calculate the positions weights for the impression events - this will be used to calculate the average click position
     , sum(item_list_index * count_item_impressions) as sum_list_impression_position

     , sum(count_item_impressions_w_filter) as count_item_impressions_w_filter
     , sum(count_item_impressions_w_size_filter) as count_item_impressions_w_size_filter
     , sum(count_item_impressions_w_price_filter) as count_item_impressions_w_price_filter
from (
      select distinct
             event_date
           , session_id
           , session_id_adj
           , user_id
           , item_id
           , item_list_index
           
           -- identify the first list per item_id per session
               , first_value(event_timestamp_utc) over w1 as first_item_impression_timestamp_utc
               , first_value(item_list_name) over w1 as first_item_impression_list
               , first_value(item_list_name_1) over w1 as first_item_impression_list_1
               , first_value(item_list_name_2) over w1 as first_item_impression_list_2
               , first_value(item_list_name_3) over w1 as first_item_impression_list_3
           
           -- identify the first story per item_id per session - event if the item was first seen on another list type
               , first_value(case when item_list_name_2 = 'campaigns' then event_timestamp_utc end) over w1 as first_item_impression_story_timestamp_utc
               , first_value(case when item_list_name_2 = 'campaigns' then item_list_name_3 end) over w1 as first_item_impression_story_id

           -- calculate total impressions
           , count(event_timestamp_utc) over w2 as count_item_impressions
          
           -- calculate impressions with and active filter
           , count(case when active_filter_flag = true then event_timestamp_utc end) over w2 as count_item_impressions_w_filter
           
           -- calculate the impressions with a size or price active filter
           , count(case when active_filter like '%size%' then event_timestamp_utc end) over w2 as count_item_impressions_w_size_filter
           , count(case when active_filter like '%price%' then event_timestamp_utc end) over w2 as count_item_impressions_w_price_filter
      from {{ ref('ga_events_view_item_list_index') }}
      where 
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
          event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
      {% else %}
          event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
      {% endif %}
      --
      and item_id is not null
      window w1 as (partition by event_date, session_id, item_id order by event_timestamp_utc)
           , w2 as (partition by event_date, session_id, item_id, item_list_index)
     )
group by 1,2,3,4,5
)


-- identify the number of unique story_ids per product, per session
, stories_per_item as (
select distinct
       event_date
     , session_id
     , item_id
     -- calculate the unique story_ids per product - ised to calculate is_multiple_stories flag below
     , count(distinct item_list_name_3) as unique_stories_w_impression
from {{ ref('ga_events_view_item_list_index') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
{% endif %}
--
and item_list_name_2 = 'campaigns'
and item_id is not null
group by 1,2,3
)


-- extract and aggregate item click data
-- aggregate per date, session, prduct and position
-- then aggregate again but drop the position - this allows us to calculate the weights for the avg position calculations
, select_item as (
select distinct
       event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id

     , sum(count_item_clicks) as count_item_clicks

     -- calculate the positions weights for the click events - this will be used to calculate the average click position
     , sum(item_list_index * count_item_clicks) as sum_list_click_position

     , sum(count_item_clicks_w_filter) as count_item_clicks_w_filter
     , sum(count_item_clicks_w_size_filter) as count_item_clicks_w_size_filter
     , sum(count_item_clicks_w_price_filter) as count_item_clicks_w_price_filter
from (
      select distinct
             event_date
           , session_id
           , session_id_adj
           , user_id
           , item_id
           , item_list_index
           , count(event_timestamp_utc) as count_item_clicks

           -- calculate impressions with and active filter
           , count(case when active_filter_flag = true then event_timestamp_utc end) as count_item_clicks_w_filter

           -- calculate the clicks with a size or price active filter
           , count(case when active_filter like '%size%' then event_timestamp_utc end) as count_item_clicks_w_size_filter
           , count(case when active_filter like '%price%' then event_timestamp_utc end) as count_item_clicks_w_price_filter
      from {{ ref('ga_events_select_item') }}
      where 
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
          event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
      {% else %}
          event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
      {% endif %}
      --
      and item_id is not null
      group by 1,2,3,4,5,6
     )
group by 1,2,3,4,5
)


-- extract and aggredate other item engagement data
, other_engagement as (
select distinct
       event_date
     , session_id
     , session_id_adj
     , user_id
     , item_id

     -- Item Clicks
    --  , count(case when event_name = 'select_item' then event_timestamp_utc end) as count_item_clicks
     
     -- calculate the total sum of the positions for the click events
     -- this will later be used to calculate the average click position
    --  , sum(case when event_name = 'select_item' then item_list_index end) as sum_list_click_position
     
     -- calculate impressions with and active filter
     -- ignore null, undefined, [object object], and JUST friendly_category active filter values
     -- to simplify the logic, replace the non-word caracters (including spaces) in the active_filter string -> price: 1, designer: 7, materials: 3, patterns: 1 == price,designer,materials,patterns / friendly_category: 8 == friendly_category
    --  , count(case when event_name = 'select_item' and active_filter is not null and not regexp_like(trim(regexp_replace(active_filter,'\W+\d+| ','')), '^\[object|undefined|^friendly_category$') then event_timestamp_utc end) as count_item_clicks_w_filter
     
     -- calculate the clicks with size and price filter
    --  , count(case when event_name = 'select_item' and active_filter like '%size%' then event_timestamp_utc end) as count_item_clicks_w_size_filter
    --  , count(case when event_name = 'select_item' and active_filter like '%price%' then event_timestamp_utc end) as count_item_clicks_w_price_filter
     
     -- Item Views
     , count(case when event_name = 'view_item' then event_timestamp_utc end) as count_view_item

     -- Item A2C events
      -- A2C overall
     , count(case when event_name = 'add_to_cart' then event_timestamp_utc end) as count_addtocart

      -- A2C split per location
     , count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as count_addtocart_pdp
     , count(case when event_name = 'add_to_cart' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_addtocart_wishlist
     , count(case when event_name = 'add_to_cart' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_addtocart_cart

      -- PDP A2C split per click_type
     , count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'button' then event_timestamp_utc end) as count_addtocart_pdp_button
     , count(case when event_name = 'add_to_cart' and page_screen in ('product detail', '/product.htm', '/cart_success.htm') and click_type = 'product image button' then event_timestamp_utc end) as count_addtocart_pdp_product_image

     -- Item A2W events
      -- A2W overall
     , count(case when event_name = 'add_to_wishlist' then event_timestamp_utc end) as count_addtowishlist 

      -- A2W split per location
     , count(case when event_name = 'add_to_wishlist' and page_screen in ('home', '/home.htm') then event_timestamp_utc end) as count_addtowishlist_home

     , count(case when event_name = 'add_to_wishlist' 
                       and page_screen in ('product detail', '/product.htm')
                       and not regexp_like(coalesce(item_list_name,'undefined'),'(?i)you might|your recently|^cart|similar|matching|favourite designer|standard designer|topseller') 
                  then event_timestamp_utc
             end) as count_addtowishlist_pdp
             
     , count(case when event_name = 'add_to_wishlist' 
                       and (regexp_like(page_screen,'product list') or page_screen in ('/new_category.htm', '/category.htm','/designer_shop_category.htm', '/search.htm')) 
                  then event_timestamp_utc
             end) as count_addtowishlist_plp

     , count(case when event_name = 'add_to_wishlist' 
                       and page_screen = '/cart.htm' then event_timestamp_utc 
             end) as count_addtowishlist_cart

     , count(case when event_name = 'add_to_wishlist' 
                       and (regexp_like(item_list_id,'product slider') or regexp_like(item_list_name,'you might also like|your recently viewed items|matching products|similar products|favourite designer|standard designer|topseller')) 
                  then event_timestamp_utc
             end) as count_addtowishlist_slider

      -- PDP A2W split per click _type
     , count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'button' then event_timestamp_utc end) as count_addtowishlist_pdp_button
     , count(case when event_name = 'add_to_wishlist' and page_screen in ('product detail', '/product.htm') and click_type = 'product image button' then event_timestamp_utc end) as count_addtowishlist_pdp_product_image

     -- PDP size selector + size selector tab
     , count(case when event_name = 'open_size_selector' then event_timestamp_utc end) as count_open_sizeselector
     , count(case when event_name = 'select_size_from_selector' then event_timestamp_utc end) as count_select_sizeselector
     , count(case when event_name = 'select_size_from_selector' and size_type = 'eu size' then event_timestamp_utc end) as count_select_sizeselector_eu_size
     , count(case when event_name = 'select_size_from_selector' and size_type = 'brand size' then event_timestamp_utc end) as count_select_sizeselector_brand_size

     , count(case when event_name = 'view_element' and element = 'size selector tab' then event_timestamp_utc end) as count_view_sizeselector_tab
     , count(case when event_name = 'click_element' and element = 'size selector tab' then event_timestamp_utc end) as count_click_sizeselector_tab
         -- at some point the size tab data was in the size_type rather than the click_type, so below we adjust for that
     , count(case when event_name = 'click_element' and element = 'size selector tab' and coalesce(click_type, size_type) = 'eu size' then event_timestamp_utc end) as count_click_sizeselector_tab_eu_size
     , count(case when event_name = 'click_element' and element = 'size selector tab' and coalesce(click_type, size_type) = 'brand size' then event_timestamp_utc end) as count_click_sizeselector_tab_brand_size

     -- PDP size selector split by location
     , count(case when event_name = 'open_size_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as count_open_sizeselector_pdp
     , count(case when event_name = 'open_size_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_open_sizeselector_wishlist
     , count(case when event_name = 'open_size_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_open_sizeselector_cart

     , count(case when event_name = 'select_size_from_selector' and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as count_select_sizeselector_pdp
     , count(case when event_name = 'select_size_from_selector' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_select_sizeselector_wishlist
     , count(case when event_name = 'select_size_from_selector' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_select_sizeselector_cart

     -- PDP size chart
     , count(case when event_name = 'click_size_chart' then event_timestamp_utc end) as count_click_size_chart

     -- PDP product image
     , count(case when event_name = 'click_product_image' then event_timestamp_utc end) as count_click_productimage
     , count(case when event_name = 'click_product_image_zoom' then event_timestamp_utc end) as count_click_productimage_zoom

     -- PDP colour selector
     , count(case when event_name = 'view_colour_selector' then event_timestamp_utc end) as count_view_colour_selector
     , count(case when event_name = 'click_colour_selector' then event_timestamp_utc end) as count_click_colour_selector

     -- PDP share
     , count(case when event_name = 'share' then event_timestamp_utc end) as count_start_share_process
     , count(case when event_name = 'share' and method is not null then event_timestamp_utc end) as count_complete_share_process

     -- PDP screenshot - screenshots can also happen on the product zoom screen
     , count(case when event_name = 'create_screenshot' and page_screen in ('product detail','product detail zoom', '/product.htm', '/cart_success.htm') then event_timestamp_utc end) as count_create_screenshot_pdp

     -- PDP click designer name
     , count(case when event_name = 'click_designer_name' then event_timestamp_utc end) as count_click_designer_name

     -- Notify Me
       -- Notify Me overall
     , count(case when event_name = 'click_notify_me' then event_timestamp_utc end) as count_notify_me

       -- Notify Me split by location
     , count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') then event_timestamp_utc end) as count_notify_me_pdp
     , count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') then event_timestamp_utc end) as count_notify_me_wishlist

       -- PDP Notify Me split by click type
     , count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') and click_type = 'button' then event_timestamp_utc end) as count_notify_me_pdp_button
     , count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') and click_type = 'product image button' then event_timestamp_utc end) as count_notify_me_pdp_product_image
     , count(case when event_name = 'click_notify_me' and page_screen in ('product detail', '/product.htm','/wish_list_success.htm') and click_type = 'link' then event_timestamp_utc end) as count_notify_me_pdp_link

       -- Wishlist Notify Me split by click type
     , count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') and click_type = 'button' then event_timestamp_utc end) as count_notify_me_wishlist_button
     , count(case when event_name = 'click_notify_me' and page_screen in ('wishlist', '/personal_wish_list.htm') and click_type = 'link' then event_timestamp_utc end) as count_notify_me_wishlist_link

     -- PDP product details
     , count(case when event_name = 'view_element' and element = 'product information' then event_timestamp_utc end) as count_view_product_information
     , count(case when event_name = 'view_element' and element = 'fit and measurements' then event_timestamp_utc end) as count_view_fit_and_measurement
     , count(case when event_name = 'view_element' and element = 'materials and care' then event_timestamp_utc end) as count_view_materials_and_care

     , count(case when event_name = 'click_element' and element = 'product information' and click_type = 'collapse' then event_timestamp_utc end) as count_collapse_product_information
     , count(case when event_name = 'click_element' and element = 'fit and measurements' and click_type = 'collapse' then event_timestamp_utc end) as count_collapse_fit_and_measurements
     , count(case when event_name = 'click_element' and element = 'materials and care' and click_type = 'collapse' then event_timestamp_utc end) as count_collapse_materials_and_care

     , count(case when event_name = 'click_element' and element = 'product information' and click_type = 'expand' then event_timestamp_utc end) as count_expand_product_information
     , count(case when event_name = 'click_element' and element = 'fit and measurements' and click_type = 'expand' then event_timestamp_utc end) as count_expand_fit_and_measurements
     , count(case when event_name = 'click_element' and element = 'materials and care' and click_type = 'expand' then event_timestamp_utc end) as count_expand_materials_and_care

     -- PDP voucher banner copy code
     , count(case when event_name = 'click_element' and element = 'voucher_banner' then event_timestamp_utc end) as count_copy_voucher_code_from_banner_pdp

     -- Purchases
     , count(case when event_name = 'purchase' then event_timestamp_utc end) as count_purchase

from {{ ref('ga_events') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-04-01') and date('2024-04-01') --{{var("end_dt_1")}}
{% endif %}
--
and item_id is not null
and event_name in (
                --    'select_item',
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
group by 1,2,3,4,5
)


-- create item_base data
, item_base as (
select distinct event_date, session_id, session_id_adj, user_id, item_id from view_item_list
union distinct
select distinct event_date, session_id, session_id_adj, user_id, item_id from select_item
union distinct
select distinct event_date, session_id, session_id_adj, user_id, item_id from other_engagement

-- select coalesce(a.event_date, b.event_date, c.event_date) as event_date
--      , coalesce(a.session_id, b.session_id, c.session_id) as session_id
--      , coalesce(a.session_id_adj, b.session_id_adj, c.session_id_adj) as session_id_adj
--     --  , coalesce(a.user_id, b.user_id, c.user_id) as user_id
--      , coalesce(a.item_id, b.item_id, c.item_id) as item_id 
-- from view_item_list a
-- full outer join
--      select_item b
-- on a.event_date = b.event_date and a.session_id = b.session_id and a.session_id_adj = b.session_id_adj /*and a.user_id = b.user_id*/ and a.item_id = b.item_id
-- full outer join
--      other_engagement c
-- on a.event_date = c.event_date and a.session_id = c.session_id and a.session_id_adj = c.session_id_adj /*and a.user_id = c.user_id*/ and a.item_id = c.item_id

)


-- merge all aggregation data together
select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.event_date
     , a.session_id
     , a.session_id_adj
     , a.user_id
     , regexp_extract(a.item_id,'^\d+') as product_id
     , case when regexp_like(a.item_id,'__') then regexp_extract(a.item_id,'\d+$') end as product_color_code
     --
     , i.first_item_impression_timestamp_utc
     , i.first_item_impression_list
     , i.first_item_impression_list_1
     , i.first_item_impression_list_2
     , i.first_item_impression_list_3
     , i.first_item_impression_story_timestamp_utc
     , i.first_item_impression_story_id
     , s.unique_stories_w_impression > 1 as is_multiple_stories
     --
     , cast(i.count_item_impressions as double) as count_item_impressions
     , cast(i.sum_list_impression_position as double) as sum_list_impression_position
     , cast(i.count_item_impressions_w_filter as double) as count_item_impressions_w_filter
     , cast(i.count_item_impressions_w_size_filter as double) as count_item_impressions_w_size_filter
     , cast(i.count_item_impressions_w_price_filter as double) as count_item_impressions_w_price_filter
     --
     , cast(c.count_item_clicks as double) as count_item_clicks
     , cast(c.sum_list_click_position as double) as sum_list_click_position 
     , cast(c.count_item_clicks_w_filter as double) as count_item_clicks_w_filter
     , cast(c.count_item_clicks_w_size_filter as double) as count_item_clicks_w_size_filter
     , cast(c.count_item_clicks_w_price_filter as double) as count_item_clicks_w_price_filter
     --
     , cast(e.count_view_item as double) as count_view_item
     , cast(e.count_addtocart as double) as count_addtocart
     , cast(e.count_addtocart_pdp as double) as count_addtocart_pdp
     , cast(e.count_addtocart_wishlist as double) as count_addtocart_wishlist
     , cast(e.count_addtocart_cart as double) as count_addtocart_cart
     , cast(e.count_addtocart_pdp_button as double) as count_addtocart_pdp_button
     , cast(e.count_addtocart_pdp_product_image as double) as count_addtocart_pdp_product_image
     , cast(e.count_addtowishlist as double) as count_addtowishlist
     , cast(e.count_addtowishlist_home as double) as count_addtowishlist_home
     , cast(e.count_addtowishlist_pdp as double) as count_addtowishlist_pdp
     , cast(e.count_addtowishlist_plp as double) as count_addtowishlist_plp
     , cast(e.count_addtowishlist_cart as double) as count_addtowishlist_cart
     , cast(e.count_addtowishlist_slider as double) as count_addtowishlist_slider
     , cast(e.count_addtowishlist_pdp_button as double) as count_addtowishlist_pdp_button
     , cast(e.count_addtowishlist_pdp_product_image as double) as count_addtowishlist_pdp_product_image
     , cast(e.count_open_sizeselector as double) as count_open_sizeselector
     , cast(e.count_select_sizeselector as double) as count_select_sizeselector
     , cast(e.count_select_sizeselector_eu_size as double) as count_select_sizeselector_eu_size
     , cast(e.count_select_sizeselector_brand_size as double) as count_select_sizeselector_brand_size
     , cast(e.count_view_sizeselector_tab as double) as count_view_sizeselector_tab
     , cast(e.count_click_sizeselector_tab as double) as count_click_sizeselector_tab
     , cast(e.count_click_sizeselector_tab_eu_size as double) as count_click_sizeselector_tab_eu_size
     , cast(e.count_click_sizeselector_tab_brand_size as double) as count_click_sizeselector_tab_brand_size
     , cast(e.count_open_sizeselector_pdp as double) as count_open_sizeselector_pdp
     , cast(e.count_open_sizeselector_wishlist as double) as count_open_sizeselector_wishlist
     , cast(e.count_open_sizeselector_cart as double) as count_open_sizeselector_cart
     , cast(e.count_select_sizeselector_pdp as double) as count_select_sizeselector_pdp
     , cast(e.count_select_sizeselector_wishlist as double) as count_select_sizeselector_wishlist
     , cast(e.count_select_sizeselector_cart as double) as count_select_sizeselector_cart
     , cast(e.count_click_size_chart as double) as count_click_size_chart
     , cast(e.count_click_productimage as double) as count_click_productimage
     , cast(e.count_click_productimage_zoom as double) as count_click_productimage_zoom
     , cast(e.count_view_colour_selector as double) as count_view_colour_selector
     , cast(e.count_click_colour_selector as double) as count_click_colour_selector
     , cast(e.count_start_share_process as double) as count_start_share_process
     , cast(e.count_complete_share_process as double) as count_complete_share_process
     , cast(e.count_create_screenshot_pdp as double) as count_create_screenshot_pdp
     , cast(e.count_click_designer_name as double) as count_click_designer_name
     , cast(e.count_notify_me as double) as count_notify_me
     , cast(e.count_notify_me_pdp as double) as count_notify_me_pdp
     , cast(e.count_notify_me_wishlist as double) as count_notify_me_wishlist
     , cast(e.count_notify_me_pdp_button as double) as count_notify_me_pdp_button
     , cast(e.count_notify_me_pdp_product_image as double) as count_notify_me_pdp_product_image
     , cast(e.count_notify_me_pdp_link as double) as count_notify_me_pdp_link
     , cast(e.count_notify_me_wishlist_button as double) as count_notify_me_wishlist_button
     , cast(e.count_notify_me_wishlist_link as double) as count_notify_me_wishlist_link
     , cast(e.count_view_product_information as double) as count_view_product_information
     , cast(e.count_view_fit_and_measurement as double) as count_view_fit_and_measurement
     , cast(e.count_view_materials_and_care as double) as count_view_materials_and_care
     , cast(e.count_collapse_product_information as double) as count_collapse_product_information
     , cast(e.count_collapse_fit_and_measurements as double) as count_collapse_fit_and_measurements
     , cast(e.count_collapse_materials_and_care as double) as count_collapse_materials_and_care
     , cast(e.count_expand_product_information as double) as count_expand_product_information
     , cast(e.count_expand_fit_and_measurements as double) as count_expand_fit_and_measurements
     , cast(e.count_expand_materials_and_care as double) as count_expand_materials_and_care
     , cast(e.count_copy_voucher_code_from_banner_pdp as double) as count_copy_voucher_code_from_banner_pdp
     , cast(e.count_purchase as double) as count_purchase

from item_base a
left join view_item_list i   on a.event_date = i.event_date and a.session_id = i.session_id and a.user_id = i.user_id and a.item_id = i.item_id
left join stories_per_item s on a.event_date = s.event_date and a.session_id = s.session_id and a.item_id = s.item_id
left join select_item c      on a.event_date = c.event_date and a.session_id = c.session_id and a.user_id = c.user_id and a.item_id = c.item_id
left join other_engagement e on a.event_date = e.event_date and a.session_id = e.session_id and a.user_id = e.user_id and a.item_id = e.item_id