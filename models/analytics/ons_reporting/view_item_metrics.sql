{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level0"],
    )
}}


with orders as (
select order_date
	 , session_id
	 , product_id
	 , product_color_code 
	 , sum(qty_items_ordered) as count_items_ordered
	 , sum(qty_items_sold) as count_items_sold
	 , sum(amt_nmv_anticipated) as amt_nmv_anticipated
from {{ ref("fct_order_item") }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    order_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    order_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
--
and is_tracked = true
group by 1,2,3,4
)


, session_agg as (
select a.session_id_adj
     , a.product_id
     , a.product_color_code
     , max(a.first_item_impression_list) as first_item_impression_list
     , max(a.is_luxury_impression_list) as is_luxury_impression_list
     , max(a.first_item_impression_story_id) as first_item_impression_story_id
     , max(a.is_multiple_impression_stories) as is_multiple_impression_stories
     , max(a.first_item_click_list) as first_item_click_list
     , max(a.is_luxury_click_list) as is_luxury_click_list
     , max(a.first_item_click_story_id) as first_item_click_story_id
     , max(a.is_multiple_click_stories) as is_multiple_click_stories
     --
     , sum(a.count_item_impressions) as count_item_impressions
     , sum(a.sum_list_impression_position) as sum_list_impression_position
     , sum(a.count_item_impressions_w_any_filter) as count_item_impressions_w_any_filter
     , sum(a.count_item_impressions_w_valid_filter) as count_item_impressions_w_valid_filter
     , sum(a.count_item_impressions_w_size_filter) as count_item_impressions_w_size_filter
     , sum(a.count_item_impressions_w_price_filter) as count_item_impressions_w_price_filter
     , sum(a.count_item_impressions_w_designer_filter) as count_item_impressions_w_designer_filter
     , sum(a.count_item_impressions_w_colour_filter) as count_item_impressions_w_colour_filter
     , sum(a.count_item_impressions_w_sleevelength_filter) as count_item_impressions_w_sleevelength_filter
     , sum(a.count_item_impressions_w_length_filter) as count_item_impressions_w_length_filter
     , sum(a.count_item_impressions_w_ai_filter) as count_item_impressions_w_ai_filter
     , sum(a.count_item_clicks) as count_item_clicks
     , sum(a.sum_list_click_position) as sum_list_click_position
     , sum(a.count_item_clicks_w_any_filter) as count_item_clicks_w_any_filter
     , sum(a.count_item_clicks_w_valid_filter) as count_item_clicks_w_valid_filter
     , sum(a.count_item_clicks_w_size_filter) as count_item_clicks_w_size_filter
     , sum(a.count_item_clicks_w_price_filter) as count_item_clicks_w_price_filter
     , sum(a.count_item_clicks_w_designer_filter) as count_item_clicks_w_designer_filter
     , sum(a.count_item_clicks_w_colour_filter) as count_item_clicks_w_colour_filter
     , sum(a.count_item_clicks_w_sleevelength_filter) as count_item_clicks_w_sleevelength_filter
     , sum(a.count_item_clicks_w_length_filter) as count_item_clicks_w_length_filter
     , sum(a.count_item_clicks_w_ai_filter) as count_item_clicks_w_ai_filter
     , sum(a.count_view_item) as count_view_item
     , sum(a.count_addtocart) as count_addtocart
     , sum(a.count_addtocart_pdp) as count_addtocart_pdp
     , sum(a.count_addtocart_wishlist) as count_addtocart_wishlist
     , sum(a.count_addtocart_cart) as count_addtocart_cart
     , sum(a.count_addtocart_pdp_button) as count_addtocart_pdp_button
     , sum(a.count_addtocart_pdp_product_image) as count_addtocart_pdp_product_image
     , sum(a.count_addtowishlist) as count_addtowishlist
     , sum(a.count_addtowishlist_home) as count_addtowishlist_home
     , sum(a.count_addtowishlist_pdp) as count_addtowishlist_pdp
     , sum(a.count_addtowishlist_plp) as count_addtowishlist_plp
     , sum(a.count_addtowishlist_cart) as count_addtowishlist_cart
     , sum(a.count_addtowishlist_slider) as count_addtowishlist_slider
     , sum(a.count_addtowishlist_pdp_button) as count_addtowishlist_pdp_button
     , sum(a.count_addtowishlist_pdp_product_image) as count_addtowishlist_pdp_product_image
     , sum(a.count_open_sizeselector) as count_open_sizeselector
     , sum(a.count_select_sizeselector) as count_select_sizeselector
     , sum(a.count_select_sizeselector_eu_size) as count_select_sizeselector_eu_size
     , sum(a.count_select_sizeselector_brand_size) as count_select_sizeselector_brand_size
     , sum(a.count_view_sizeselector_tab) as count_view_sizeselector_tab
     , sum(a.count_click_sizeselector_tab) as count_click_sizeselector_tab
     , sum(a.count_click_sizeselector_tab_eu_size) as count_click_sizeselector_tab_eu_size
     , sum(a.count_click_sizeselector_tab_brand_size) as count_click_sizeselector_tab_brand_size
     , sum(a.count_open_sizeselector_pdp) as count_open_sizeselector_pdp
     , sum(a.count_open_sizeselector_wishlist) as count_open_sizeselector_wishlist
     , sum(a.count_open_sizeselector_cart) as count_open_sizeselector_cart
     , sum(a.count_select_sizeselector_pdp) as count_select_sizeselector_pdp
     , sum(a.count_select_sizeselector_wishlist) as count_select_sizeselector_wishlist
     , sum(a.count_select_sizeselector_cart) as count_select_sizeselector_cart
     , sum(a.count_click_size_chart) as count_click_size_chart
     , sum(a.count_click_productimage) as count_click_productimage
     , sum(a.count_click_productimage_zoom) as count_click_productimage_zoom
     , sum(a.count_view_colour_selector) as count_view_colour_selector
     , sum(a.count_click_colour_selector) as count_click_colour_selector
     , sum(a.count_start_share_process) as count_start_share_process
     , sum(a.count_complete_share_process) as count_complete_share_process
     , sum(a.count_create_screenshot_pdp) as count_create_screenshot_pdp
     , sum(a.count_click_designer_name) as count_click_designer_name
     , sum(a.count_notify_me) as count_notify_me
     , sum(a.count_notify_me_pdp) as count_notify_me_pdp
     , sum(a.count_notify_me_wishlist) as count_notify_me_wishlist
     , sum(a.count_notify_me_pdp_button) as count_notify_me_pdp_button
     , sum(a.count_notify_me_pdp_product_image) as count_notify_me_pdp_product_image
     , sum(a.count_notify_me_pdp_link) as count_notify_me_pdp_link
     , sum(a.count_notify_me_wishlist_button) as count_notify_me_wishlist_button
     , sum(a.count_notify_me_wishlist_link) as count_notify_me_wishlist_link
     , sum(a.count_view_product_information) as count_view_product_information
     , sum(a.count_view_fit_and_measurement) as count_view_fit_and_measurement
     , sum(a.count_view_materials_and_care) as count_view_materials_and_care
     , sum(a.count_collapse_product_information) as count_collapse_product_information
     , sum(a.count_collapse_fit_and_measurements) as count_collapse_fit_and_measurements
     , sum(a.count_collapse_materials_and_care) as count_collapse_materials_and_care
     , sum(a.count_expand_product_information) as count_expand_product_information
     , sum(a.count_expand_fit_and_measurements) as count_expand_fit_and_measurements
     , sum(a.count_expand_materials_and_care) as count_expand_materials_and_care
     , sum(a.count_copy_voucher_code_from_banner_pdp) as count_copy_voucher_code_from_banner_pdp
     , sum(a.count_purchase) as count_purchase
	 --
	 , sum(o.count_items_ordered) as count_items_ordered
	 , sum(o.count_items_sold) as count_items_sold
	 , sum(o.amt_nmv_anticipated) as amt_nmv_anticipated
	 
from {{ ref("fct_session_item") }} a
left join orders o on a.event_date = o.order_date and a.session_id = o.session_id and a.product_id = o.product_id and a.product_color_code = o.product_color_code
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
--
group by 1,2,3
)	 
	 
	 
	 
, dim_sessions as (
select event_date
	 , session_id_adj
	 , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
	 , device_category
	 , application_country
	 , user_club
from {{ ref("dim_user_session") }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
)



select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , b.event_date
     , a.product_id
     , a.product_color_code
     , a.first_item_impression_list
     , a.is_luxury_impression_list
     , a.first_item_impression_story_id
     , a.is_multiple_impression_stories
     , a.first_item_click_list
     , a.is_luxury_click_list
     , a.first_item_click_story_id
     , a.is_multiple_click_stories
     --
     , b.application_environment
     , b.device_category
     , b.application_country
     , b.user_club
     --
     , cast(sum(a.count_item_impressions) as double) as count_impressions
     , cast(sum(a.sum_list_impression_position) as double) as sum_list_impression_position
     , cast(sum(a.count_item_clicks) as double) as count_clicks
     , cast(sum(a.sum_list_click_position) as double) as sum_list_click_position
     --
     , cast(count(distinct case when a.count_item_impressions > 0 					     then a.session_id_adj end) as double) as unique_impressions
     , cast(count(distinct case when a.count_item_impressions_w_any_filter > 0           then a.session_id_adj end) as double) as unique_impressions_w_any_filter
     , cast(count(distinct case when a.count_item_impressions_w_valid_filter > 0         then a.session_id_adj end) as double) as unique_impressions_w_valid_filter
     , cast(count(distinct case when a.count_item_impressions_w_size_filter > 0          then a.session_id_adj end) as double) as unique_impressions_w_size_filter
     , cast(count(distinct case when a.count_item_impressions_w_price_filter > 0         then a.session_id_adj end) as double) as unique_impressions_w_price_filter
     , cast(count(distinct case when a.count_item_impressions_w_designer_filter > 0      then a.session_id_adj end) as double) as unique_impressions_w_designer_filter
     , cast(count(distinct case when a.count_item_impressions_w_colour_filter > 0        then a.session_id_adj end) as double) as unique_impressions_w_colour_filter
     , cast(count(distinct case when a.count_item_impressions_w_sleevelength_filter > 0  then a.session_id_adj end) as double) as unique_impressions_w_sleevelength_filter
     , cast(count(distinct case when a.count_item_impressions_w_length_filter > 0        then a.session_id_adj end) as double) as unique_impressions_w_length_filter
     , cast(count(distinct case when a.count_item_impressions_w_ai_filter > 0            then a.session_id_adj end) as double) as unique_impressions_w_ai_filter
     , cast(count(distinct case when a.count_item_clicks > 0                             then a.session_id_adj end) as double) as unique_clicks
     , cast(count(distinct case when a.count_item_clicks_w_any_filter > 0                then a.session_id_adj end) as double) as unique_clicks_w_any_filter
     , cast(count(distinct case when a.count_item_clicks_w_valid_filter > 0              then a.session_id_adj end) as double) as unique_clicks_w_valid_filter
     , cast(count(distinct case when a.count_item_clicks_w_size_filter > 0               then a.session_id_adj end) as double) as unique_clicks_w_size_filter
     , cast(count(distinct case when a.count_item_clicks_w_price_filter > 0              then a.session_id_adj end) as double) as unique_clicks_w_price_filter
     , cast(count(distinct case when a.count_item_clicks_w_designer_filter > 0           then a.session_id_adj end) as double) as unique_clicks_w_designer_filter
     , cast(count(distinct case when a.count_item_clicks_w_colour_filter > 0             then a.session_id_adj end) as double) as unique_clicks_w_colour_filter
     , cast(count(distinct case when a.count_item_clicks_w_sleevelength_filter > 0       then a.session_id_adj end) as double) as unique_clicks_w_sleevelength_filter
     , cast(count(distinct case when a.count_item_clicks_w_length_filter > 0             then a.session_id_adj end) as double) as unique_clicks_w_length_filter
     , cast(count(distinct case when a.count_item_clicks_w_ai_filter > 0                 then a.session_id_adj end) as double) as unique_clicks_w_ai_filter
     , cast(count(distinct case when a.count_view_item > 0                               then a.session_id_adj end) as double) as unique_view_item
     , cast(count(distinct case when a.count_addtocart > 0                               then a.session_id_adj end) as double) as unique_addtocart
     , cast(count(distinct case when a.count_addtocart_pdp > 0                           then a.session_id_adj end) as double) as unique_addtocart_pdp
     , cast(count(distinct case when a.count_addtocart_wishlist > 0                      then a.session_id_adj end) as double) as unique_addtocart_wishlist
     , cast(count(distinct case when a.count_addtocart_cart > 0                          then a.session_id_adj end) as double) as unique_addtocart_cart
     , cast(count(distinct case when a.count_addtocart_pdp_button > 0                    then a.session_id_adj end) as double) as unique_addtocart_pdp_button
     , cast(count(distinct case when a.count_addtocart_pdp_product_image > 0             then a.session_id_adj end) as double) as unique_addtocart_pdp_product_image
     , cast(count(distinct case when a.count_addtowishlist > 0                           then a.session_id_adj end) as double) as unique_addtowishlist
     , cast(count(distinct case when a.count_addtowishlist_home > 0                      then a.session_id_adj end) as double) as unique_addtowishlist_home
     , cast(count(distinct case when a.count_addtowishlist_pdp > 0                       then a.session_id_adj end) as double) as unique_addtowishlist_pdp
     , cast(count(distinct case when a.count_addtowishlist_plp > 0                       then a.session_id_adj end) as double) as unique_addtowishlist_plp
     , cast(count(distinct case when a.count_addtowishlist_cart > 0                      then a.session_id_adj end) as double) as unique_addtowishlist_cart
     , cast(count(distinct case when a.count_addtowishlist_slider > 0                    then a.session_id_adj end) as double) as unique_addtowishlist_slider
     , cast(count(distinct case when a.count_addtowishlist_pdp_button > 0                then a.session_id_adj end) as double) as unique_addtowishlist_pdp_button
     , cast(count(distinct case when a.count_addtowishlist_pdp_product_image > 0         then a.session_id_adj end) as double) as unique_addtowishlist_pdp_product_image
     , cast(count(distinct case when a.count_open_sizeselector > 0                       then a.session_id_adj end) as double) as unique_open_sizeselector
     , cast(count(distinct case when a.count_select_sizeselector > 0                     then a.session_id_adj end) as double) as unique_select_sizeselector
     , cast(count(distinct case when a.count_select_sizeselector_eu_size > 0             then a.session_id_adj end) as double) as unique_select_sizeselector_eu_size
     , cast(count(distinct case when a.count_select_sizeselector_brand_size > 0          then a.session_id_adj end) as double) as unique_select_sizeselector_brand_size
     , cast(count(distinct case when a.count_view_sizeselector_tab > 0                   then a.session_id_adj end) as double) as unique_view_sizeselector_tab
     , cast(count(distinct case when a.count_click_sizeselector_tab > 0                  then a.session_id_adj end) as double) as unique_click_sizeselector_tab
     , cast(count(distinct case when a.count_click_sizeselector_tab_eu_size > 0          then a.session_id_adj end) as double) as unique_click_sizeselector_tab_eu_size
     , cast(count(distinct case when a.count_click_sizeselector_tab_brand_size > 0       then a.session_id_adj end) as double) as unique_click_sizeselector_tab_brand_size
     , cast(count(distinct case when a.count_open_sizeselector_pdp > 0                   then a.session_id_adj end) as double) as unique_open_sizeselector_pdp
     , cast(count(distinct case when a.count_open_sizeselector_wishlist > 0              then a.session_id_adj end) as double) as unique_open_sizeselector_wishlist
     , cast(count(distinct case when a.count_open_sizeselector_cart > 0                  then a.session_id_adj end) as double) as unique_open_sizeselector_cart
     , cast(count(distinct case when a.count_select_sizeselector_pdp > 0                 then a.session_id_adj end) as double) as unique_select_sizeselector_pdp
     , cast(count(distinct case when a.count_select_sizeselector_wishlist > 0            then a.session_id_adj end) as double) as unique_select_sizeselector_wishlist
     , cast(count(distinct case when a.count_select_sizeselector_cart > 0                then a.session_id_adj end) as double) as unique_select_sizeselector_cart
     , cast(count(distinct case when a.count_click_size_chart > 0                        then a.session_id_adj end) as double) as unique_click_size_chart
     , cast(count(distinct case when a.count_click_productimage > 0                      then a.session_id_adj end) as double) as unique_click_productimage
     , cast(count(distinct case when a.count_click_productimage_zoom > 0                 then a.session_id_adj end) as double) as unique_click_productimage_zoom
     , cast(count(distinct case when a.count_view_colour_selector > 0                    then a.session_id_adj end) as double) as unique_view_colour_selector
     , cast(count(distinct case when a.count_click_colour_selector > 0                   then a.session_id_adj end) as double) as unique_click_colour_selector
     , cast(count(distinct case when a.count_start_share_process > 0                     then a.session_id_adj end) as double) as unique_start_share_process
     , cast(count(distinct case when a.count_complete_share_process > 0                  then a.session_id_adj end) as double) as unique_complete_share_process
     , cast(count(distinct case when a.count_create_screenshot_pdp > 0                   then a.session_id_adj end) as double) as unique_create_screenshot_pdp
     , cast(count(distinct case when a.count_click_designer_name > 0                     then a.session_id_adj end) as double) as unique_click_designer_name
     , cast(count(distinct case when a.count_notify_me > 0                               then a.session_id_adj end) as double) as unique_notify_me
     , cast(count(distinct case when a.count_notify_me_pdp > 0                           then a.session_id_adj end) as double) as unique_notify_me_pdp
     , cast(count(distinct case when a.count_notify_me_wishlist > 0                      then a.session_id_adj end) as double) as unique_notify_me_wishlist
     , cast(count(distinct case when a.count_notify_me_pdp_button > 0                    then a.session_id_adj end) as double) as unique_notify_me_pdp_button
     , cast(count(distinct case when a.count_notify_me_pdp_product_image > 0             then a.session_id_adj end) as double) as unique_notify_me_pdp_product_image
     , cast(count(distinct case when a.count_notify_me_pdp_link > 0                      then a.session_id_adj end) as double) as unique_notify_me_pdp_link
     , cast(count(distinct case when a.count_notify_me_wishlist_button > 0               then a.session_id_adj end) as double) as unique_notify_me_wishlist_button
     , cast(count(distinct case when a.count_notify_me_wishlist_link > 0                 then a.session_id_adj end) as double) as unique_notify_me_wishlist_link
     , cast(count(distinct case when a.count_view_product_information > 0                then a.session_id_adj end) as double) as unique_view_product_information
     , cast(count(distinct case when a.count_view_fit_and_measurement > 0                then a.session_id_adj end) as double) as unique_view_fit_and_measurement
     , cast(count(distinct case when a.count_view_materials_and_care > 0                 then a.session_id_adj end) as double) as unique_view_materials_and_care
     , cast(count(distinct case when a.count_collapse_product_information > 0            then a.session_id_adj end) as double) as unique_collapse_product_information
     , cast(count(distinct case when a.count_collapse_fit_and_measurements > 0           then a.session_id_adj end) as double) as unique_collapse_fit_and_measurements
     , cast(count(distinct case when a.count_collapse_materials_and_care > 0             then a.session_id_adj end) as double) as unique_collapse_materials_and_care
     , cast(count(distinct case when a.count_expand_product_information > 0              then a.session_id_adj end) as double) as unique_expand_product_information
     , cast(count(distinct case when a.count_expand_fit_and_measurements > 0             then a.session_id_adj end) as double) as unique_expand_fit_and_measurements
     , cast(count(distinct case when a.count_expand_materials_and_care > 0               then a.session_id_adj end) as double) as unique_expand_materials_and_care
     , cast(count(distinct case when a.count_copy_voucher_code_from_banner_pdp > 0       then a.session_id_adj end) as double) as unique_copy_voucher_code_from_banner_pdp
     , cast(count(distinct case when a.count_purchase > 0                                then a.session_id_adj end) as double) as unique_purchase

from session_agg a
left join dim_sessions b on a.session_id_adj = b.session_id_adj
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16