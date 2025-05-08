{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","once"],
    )
}}


-- pull impressions derived table
with view_item_list as (
select *
from {{ ref('dt_session_item_impressions') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
)


-- pull clicks derived table
, select_item as (
select *
from {{ ref('dt_session_item_clicks') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
)


-- pull engagement derived table
, other_engagement as (
select *
from {{ ref('dt_session_item_engagement') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
)


-- create item_base data
, item_base as (
select event_date, session_id, session_id_adj, user_id, item_id
from (
      select event_date, session_id, session_id_adj, user_id, item_id from view_item_list group by 1,2,3,4,5
      union all
      select event_date, session_id, session_id_adj, user_id, item_id from select_item group by 1,2,3,4,5
      union all
      select event_date, session_id, session_id_adj, user_id, item_id from other_engagement group by 1,2,3,4,5
     )
group by 1,2,3,4,5
)


-- merge all aggregation data together
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.event_date
     , a.session_id
     , a.session_id_adj
     , a.user_id
     , regexp_extract(a.item_id,'^\d+') as product_id
     , case when regexp_like(a.item_id,'__') then regexp_extract(a.item_id,'\d+$') end as product_color_code
     --
     , i.first_item_impression_list
     , coalesce(i.is_luxury_impression_list, false) as is_luxury_impression_list
     , i.first_item_impression_story_id
     , coalesce(i.unique_stories_w_impression > 0, false) as is_multiple_impression_stories
     --
     , c.first_item_click_list
     , coalesce(c.is_luxury_click_list, false) as is_luxury_click_list
     , c.first_item_click_story_id
     , coalesce(c.unique_stories_w_click > 0, false) as is_multiple_click_stories
     --
     , i.count_item_impressions
     , i.sum_list_impression_position
     , i.count_item_impressions_w_any_filter
     , i.count_item_impressions_w_valid_filter
     , i.count_item_impressions_w_size_filter
     , i.count_item_impressions_w_price_filter
     , i.count_item_impressions_w_designer_filter
     , i.count_item_impressions_w_colour_filter
     , i.count_item_impressions_w_sleevelength_filter
     , i.count_item_impressions_w_length_filter
     , i.count_item_impressions_w_ai_filter
     --
     , c.count_item_clicks
     , c.sum_list_click_position
     , c.count_item_clicks_w_any_filter
     , c.count_item_clicks_w_valid_filter
     , c.count_item_clicks_w_size_filter
     , c.count_item_clicks_w_price_filter
     , c.count_item_clicks_w_designer_filter
     , c.count_item_clicks_w_colour_filter
     , c.count_item_clicks_w_sleevelength_filter
     , c.count_item_clicks_w_length_filter
     , c.count_item_clicks_w_ai_filter
     --
     , e.count_view_item
     , e.count_addtocart
     , e.count_addtocart_pdp
     , e.count_addtocart_wishlist
     , e.count_addtocart_cart
     , e.count_addtocart_pdp_button
     , e.count_addtocart_pdp_product_image
     , e.count_addtowishlist
     , e.count_addtowishlist_home
     , e.count_addtowishlist_pdp
     , e.count_addtowishlist_plp
     , e.count_addtowishlist_cart
     , e.count_addtowishlist_slider
     , e.count_addtowishlist_pdp_button
     , e.count_addtowishlist_pdp_product_image
     , e.count_open_sizeselector
     , e.count_select_sizeselector
     , e.count_select_sizeselector_eu_size
     , e.count_select_sizeselector_brand_size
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
     , e.count_click_size_chart
     , e.count_click_productimage
     , e.count_click_productimage_zoom
     , e.count_view_colour_selector
     , e.count_click_colour_selector
     , e.count_start_share_process
     , e.count_complete_share_process
     , e.count_create_screenshot_pdp
     , e.count_click_designer_name
     , e.count_notify_me
     , e.count_notify_me_pdp
     , e.count_notify_me_wishlist
     , e.count_notify_me_pdp_button
     , e.count_notify_me_pdp_product_image
     , e.count_notify_me_pdp_link
     , e.count_notify_me_wishlist_button
     , e.count_notify_me_wishlist_link
     , e.count_view_product_information
     , e.count_view_fit_and_measurements
     , e.count_view_materials_and_care
     , e.count_collapse_product_information
     , e.count_collapse_fit_and_measurements
     , e.count_collapse_materials_and_care
     , e.count_expand_product_information
     , e.count_expand_fit_and_measurements
     , e.count_expand_materials_and_care
     , e.count_copy_voucher_code_from_banner_pdp
     , e.count_purchase

from item_base a
left join view_item_list i   on a.event_date = i.event_date and a.session_id = i.session_id and a.user_id = i.user_id and a.item_id = i.item_id
left join select_item c      on a.event_date = c.event_date and a.session_id = c.session_id and a.user_id = c.user_id and a.item_id = c.item_id
left join other_engagement e on a.event_date = e.event_date and a.session_id = e.session_id and a.user_id = e.user_id and a.item_id = e.item_id
