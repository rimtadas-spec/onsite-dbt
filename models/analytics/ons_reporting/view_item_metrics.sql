{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level5","many"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
{% set date_43    = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}



with orders as (
select order_date
	 , session_id
	 , product_id
	 , product_color_code
   , sap_style_id_with_cv_fallback
	 --
	 , sum(qty_items_ordered) as count_items_ordered
	 , sum(qty_items_returned) as count_items_returned
	 , sum(qty_items_sold) as count_items_sold
	 --
	 , sum(qty_items_sold_prediction) as count_items_sold_prediction
	 , sum(qty_items_returned_prediction) as count_items_returned_prediction
	 --
	 , cast(sum(case when order_timestamp_utc < date_add('day',-42, current_date) then qty_items_returned
	 	   			 else qty_items_returned_prediction / nullif(qty_items_sold_prediction,0) * qty_items_sold
		   		end) 
			as double) as count_items_returned_anticipated
	 --
     , sum(amt_nmv_anticipated) as amt_nmv_anticipated
from {{ ref("fct_order_item") }}
where (order_date = date( {{ date_43 }} ) or order_date between date( {{ start_date }} ) and date( {{ end_date }} ))
and is_tracked = true
group by 1,2,3,4,5
)


, dim_sessions as (
select event_date
	 , session_id
	 , max(application_environment) as application_environment
	 , max(application_country) as application_country
	 , max(user_club) as user_club
from {{ ref("dim_ga_sessions") }}
where event_date = date( {{ date_43 }} )
or event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , fct.event_date
     , fct.product_id
     , fct.product_color_code
    --  , fct.first_item_impression_list
     -- normalise the list names - this sames rows and makes it easy to read the values
    --  , case -- search
	--    		when fct.first_item_impression_list like '%/search results/%' then 'search result'
    --         when fct.first_item_impression_list like '%/no search results/%' then 'no search result'
    --         -- you might also like
    --         when fct.first_item_impression_list like '%cart success%you might also like%' then 'cart success/you might also like'
    --         when fct.first_item_impression_list like '%wishlist success%you might also like%' then 'wishlist success/you might also like'
    --         when fct.first_item_impression_list like '%product page%you might also like%' then 'you might also like'
    --         -- recently viewed items - for the moment code them all the same but leave the logic in case we need/want to change it in the future
    --         when fct.first_item_impression_list like '%home%your recently viewed items%' then 'your recently viewed items'
    --         when fct.first_item_impression_list like '%home%product slider lvp%' then 'your recently viewed items'
    --         when fct.first_item_impression_list like '%wishlist%your recently viewed items%' then 'your recently viewed items'
    --         when fct.first_item_impression_list like '%product%your recently viewed items%' then 'your recently viewed items'
    --         when fct.first_item_impression_list like '%your recently viewed items%' then 'your recently viewed items'
    --         -- favourite and standard designer
    --         when fct.first_item_impression_list like '%home%product slider favourite designer%' then 'favourite designer'
    --         when fct.first_item_impression_list like '%home%product slider standard designer%' then 'standard designer'
    --         -- boutique and luxury
    --         when fct.first_item_impression_list like '%boutique landingpage%' then replace(fct.first_item_impression_list, 'boutique','luxury')
    --         -- wishlist
    --         when fct.first_item_impression_list like '%/wishlist' then 'wishlist'
    --         -- magazine
    --         when fct.first_item_impression_list like 'magazine%' then 'magazine'
    --         --
    --         else fct.first_item_impression_list
    --    end as first_item_impression_list
    --  , fct.is_luxury_impression_list
    --  , fct.first_item_impression_story_id
    --  , fct.is_multiple_impression_stories
    --  , fct.first_item_click_list
     -- normalise the list names - this sames rows and makes it easy to read the values
     , case -- search
	   		when fct.first_item_click_list like '%/search results/%' then 'search result'
            when fct.first_item_click_list like '%/no search results/%' then 'no search result'
            -- you might also like
            when fct.first_item_click_list like '%cart success%you might also like%' then 'cart success/you might also like'
            when fct.first_item_click_list like '%wishlist success%you might also like%' then 'wishlist success/you might also like'
            when fct.first_item_click_list like '%product page%you might also like%' then 'you might also like'
            -- recently viewed items - for the moment code them all the same but leave the logic in case we need/want to change it in the future
            when fct.first_item_click_list like '%home%your recently viewed items%' then 'your recently viewed items'
            when fct.first_item_click_list like '%home%product slider lvp%' then 'your recently viewed items'
            when fct.first_item_click_list like '%wishlist%your recently viewed items%' then 'your recently viewed items'
            when fct.first_item_click_list like '%product%your recently viewed items%' then 'your recently viewed items'
            when fct.first_item_click_list like '%your recently viewed items%' then 'your recently viewed items'
            -- favourite and standard designer
            when fct.first_item_click_list like '%home%product slider favourite designer%' then 'favourite designer'
            when fct.first_item_click_list like '%home%product slider standard designer%' then 'standard designer'
            -- boutique and luxury
            when fct.first_item_click_list like '%boutique landingpage%' then replace(fct.first_item_click_list, 'boutique','luxury')
            -- wishlist
            when fct.first_item_click_list like '%/wishlist' then 'wishlist'
            -- magazine
            when fct.first_item_click_list like 'magazine%' then 'magazine'
            --
            else fct.first_item_click_list 
       end as first_item_click_list
     , fct.is_luxury_click_list
     , fct.first_item_click_story_id
     , fct.is_multiple_click_stories
     --
     , case when regexp_like(dim.application_environment,'app_i') then 'app_ios' else dim.application_environment end as application_environment
    --  , dim.device_category
     , case when dim.application_country in ('DE', 'AT', 'CH', 'HR', 'SE', 'FR', 'PL', 'NL', 'IT', 'BE') then dim.application_country else 'other' end as application_country
    --  , dim.application_country
    --  , dim.user_club
     --
     --
     , cast(sum(fct.count_item_impressions) as double) as count_impressions
     , cast(sum(fct.sum_list_impression_position) as double) as sum_list_impression_position
     , cast(sum(fct.count_item_clicks) as double) as count_clicks
     , cast(sum(fct.sum_list_click_position) as double) as sum_list_click_position
     , cast(sum(fct.count_view_item) as double) as count_view_item
     --
     , cast(count(distinct case when fct.count_item_impressions > 0 					   then fct.session_id_adj end) as double) as unique_impressions
     , cast(count(distinct case when fct.count_item_impressions_w_any_filter > 0           then fct.session_id_adj end) as double) as unique_impressions_w_any_filter
     , cast(count(distinct case when fct.count_item_impressions_w_valid_filter > 0         then fct.session_id_adj end) as double) as unique_impressions_w_valid_filter
     , cast(count(distinct case when fct.count_item_impressions_w_size_filter > 0          then fct.session_id_adj end) as double) as unique_impressions_w_size_filter
     , cast(count(distinct case when fct.count_item_impressions_w_price_filter > 0         then fct.session_id_adj end) as double) as unique_impressions_w_price_filter
     , cast(count(distinct case when fct.count_item_impressions_w_designer_filter > 0      then fct.session_id_adj end) as double) as unique_impressions_w_designer_filter
     , cast(count(distinct case when fct.count_item_impressions_w_colour_filter > 0        then fct.session_id_adj end) as double) as unique_impressions_w_colour_filter
     , cast(count(distinct case when fct.count_item_impressions_w_sleevelength_filter > 0  then fct.session_id_adj end) as double) as unique_impressions_w_sleevelength_filter
     , cast(count(distinct case when fct.count_item_impressions_w_length_filter > 0        then fct.session_id_adj end) as double) as unique_impressions_w_length_filter
     , cast(count(distinct case when fct.count_item_impressions_w_ai_filter > 0            then fct.session_id_adj end) as double) as unique_impressions_w_ai_filter
     , cast(count(distinct case when fct.count_item_clicks > 0                             then fct.session_id_adj end) as double) as unique_clicks
     , cast(count(distinct case when fct.count_item_clicks_w_any_filter > 0                then fct.session_id_adj end) as double) as unique_clicks_w_any_filter
     , cast(count(distinct case when fct.count_item_clicks_w_valid_filter > 0              then fct.session_id_adj end) as double) as unique_clicks_w_valid_filter
     , cast(count(distinct case when fct.count_item_clicks_w_size_filter > 0               then fct.session_id_adj end) as double) as unique_clicks_w_size_filter
     , cast(count(distinct case when fct.count_item_clicks_w_price_filter > 0              then fct.session_id_adj end) as double) as unique_clicks_w_price_filter
     , cast(count(distinct case when fct.count_item_clicks_w_designer_filter > 0           then fct.session_id_adj end) as double) as unique_clicks_w_designer_filter
     , cast(count(distinct case when fct.count_item_clicks_w_colour_filter > 0             then fct.session_id_adj end) as double) as unique_clicks_w_colour_filter
     , cast(count(distinct case when fct.count_item_clicks_w_sleevelength_filter > 0       then fct.session_id_adj end) as double) as unique_clicks_w_sleevelength_filter
     , cast(count(distinct case when fct.count_item_clicks_w_length_filter > 0             then fct.session_id_adj end) as double) as unique_clicks_w_length_filter
     , cast(count(distinct case when fct.count_item_clicks_w_ai_filter > 0                 then fct.session_id_adj end) as double) as unique_clicks_w_ai_filter
     , cast(count(distinct case when fct.count_view_item > 0                               then fct.session_id_adj end) as double) as unique_view_item
     , cast(count(distinct case when fct.count_addtocart > 0                               then fct.session_id_adj end) as double) as unique_addtocart
     , cast(count(distinct case when fct.count_addtocart_pdp > 0                           then fct.session_id_adj end) as double) as unique_addtocart_pdp
     , cast(count(distinct case when fct.count_addtocart_wishlist > 0                      then fct.session_id_adj end) as double) as unique_addtocart_wishlist
     , cast(count(distinct case when fct.count_addtocart_cart > 0                          then fct.session_id_adj end) as double) as unique_addtocart_cart
     , cast(count(distinct case when fct.count_addtocart_pdp_button > 0                    then fct.session_id_adj end) as double) as unique_addtocart_pdp_button
     , cast(count(distinct case when fct.count_addtocart_pdp_product_image > 0             then fct.session_id_adj end) as double) as unique_addtocart_pdp_product_image
     , cast(count(distinct case when fct.count_addtowishlist > 0                           then fct.session_id_adj end) as double) as unique_addtowishlist
     , cast(count(distinct case when fct.count_addtowishlist_home > 0                      then fct.session_id_adj end) as double) as unique_addtowishlist_home
     , cast(count(distinct case when fct.count_addtowishlist_pdp > 0                       then fct.session_id_adj end) as double) as unique_addtowishlist_pdp
     , cast(count(distinct case when fct.count_addtowishlist_plp > 0                       then fct.session_id_adj end) as double) as unique_addtowishlist_plp
     , cast(count(distinct case when fct.count_addtowishlist_cart > 0                      then fct.session_id_adj end) as double) as unique_addtowishlist_cart
     , cast(count(distinct case when fct.count_addtowishlist_slider > 0                    then fct.session_id_adj end) as double) as unique_addtowishlist_slider
     , cast(count(distinct case when fct.count_addtowishlist_pdp_button > 0                then fct.session_id_adj end) as double) as unique_addtowishlist_pdp_button
     , cast(count(distinct case when fct.count_addtowishlist_pdp_product_image > 0         then fct.session_id_adj end) as double) as unique_addtowishlist_pdp_product_image
     , cast(count(distinct case when fct.count_open_sizeselector > 0                       then fct.session_id_adj end) as double) as unique_open_sizeselector
     , cast(count(distinct case when fct.count_select_sizeselector > 0                     then fct.session_id_adj end) as double) as unique_select_sizeselector
     , cast(count(distinct case when fct.count_select_sizeselector_eu_size > 0             then fct.session_id_adj end) as double) as unique_select_sizeselector_eu_size
     , cast(count(distinct case when fct.count_select_sizeselector_brand_size > 0          then fct.session_id_adj end) as double) as unique_select_sizeselector_brand_size
     , cast(count(distinct case when fct.count_view_sizeselector_tab > 0                   then fct.session_id_adj end) as double) as unique_view_sizeselector_tab
     , cast(count(distinct case when fct.count_click_sizeselector_tab > 0                  then fct.session_id_adj end) as double) as unique_click_sizeselector_tab
     , cast(count(distinct case when fct.count_click_sizeselector_tab_eu_size > 0          then fct.session_id_adj end) as double) as unique_click_sizeselector_tab_eu_size
     , cast(count(distinct case when fct.count_click_sizeselector_tab_brand_size > 0       then fct.session_id_adj end) as double) as unique_click_sizeselector_tab_brand_size
     , cast(count(distinct case when fct.count_open_sizeselector_pdp > 0                   then fct.session_id_adj end) as double) as unique_open_sizeselector_pdp
     , cast(count(distinct case when fct.count_open_sizeselector_wishlist > 0              then fct.session_id_adj end) as double) as unique_open_sizeselector_wishlist
     , cast(count(distinct case when fct.count_open_sizeselector_cart > 0                  then fct.session_id_adj end) as double) as unique_open_sizeselector_cart
     , cast(count(distinct case when fct.count_select_sizeselector_pdp > 0                 then fct.session_id_adj end) as double) as unique_select_sizeselector_pdp
     , cast(count(distinct case when fct.count_select_sizeselector_wishlist > 0            then fct.session_id_adj end) as double) as unique_select_sizeselector_wishlist
     , cast(count(distinct case when fct.count_select_sizeselector_cart > 0                then fct.session_id_adj end) as double) as unique_select_sizeselector_cart
     , cast(count(distinct case when fct.count_click_size_chart > 0                        then fct.session_id_adj end) as double) as unique_click_size_chart
     , cast(count(distinct case when fct.count_click_productimage > 0                      then fct.session_id_adj end) as double) as unique_click_productimage
     , cast(count(distinct case when fct.count_click_productimage_zoom > 0                 then fct.session_id_adj end) as double) as unique_click_productimage_zoom
     , cast(count(distinct case when fct.count_view_colour_selector > 0                    then fct.session_id_adj end) as double) as unique_view_colour_selector
     , cast(count(distinct case when fct.count_click_colour_selector > 0                   then fct.session_id_adj end) as double) as unique_click_colour_selector
     , cast(count(distinct case when fct.count_start_share_process > 0                     then fct.session_id_adj end) as double) as unique_start_share_process
     , cast(count(distinct case when fct.count_complete_share_process > 0                  then fct.session_id_adj end) as double) as unique_complete_share_process
     , cast(count(distinct case when fct.count_create_screenshot_pdp > 0                   then fct.session_id_adj end) as double) as unique_create_screenshot_pdp
     , cast(count(distinct case when fct.count_click_designer_name > 0                     then fct.session_id_adj end) as double) as unique_click_designer_name
     , cast(count(distinct case when fct.count_notify_me > 0                               then fct.session_id_adj end) as double) as unique_notify_me
     , cast(count(distinct case when fct.count_notify_me_pdp > 0                           then fct.session_id_adj end) as double) as unique_notify_me_pdp
     , cast(count(distinct case when fct.count_notify_me_wishlist > 0                      then fct.session_id_adj end) as double) as unique_notify_me_wishlist
     , cast(count(distinct case when fct.count_notify_me_pdp_button > 0                    then fct.session_id_adj end) as double) as unique_notify_me_pdp_button
     , cast(count(distinct case when fct.count_notify_me_pdp_product_image > 0             then fct.session_id_adj end) as double) as unique_notify_me_pdp_product_image
     , cast(count(distinct case when fct.count_notify_me_pdp_link > 0                      then fct.session_id_adj end) as double) as unique_notify_me_pdp_link
     , cast(count(distinct case when fct.count_notify_me_wishlist_button > 0               then fct.session_id_adj end) as double) as unique_notify_me_wishlist_button
     , cast(count(distinct case when fct.count_notify_me_wishlist_link > 0                 then fct.session_id_adj end) as double) as unique_notify_me_wishlist_link
     , cast(count(distinct case when fct.count_view_product_information > 0                then fct.session_id_adj end) as double) as unique_view_product_information
     , cast(count(distinct case when fct.count_view_fit_and_measurements > 0               then fct.session_id_adj end) as double) as unique_view_fit_and_measurements
     , cast(count(distinct case when fct.count_view_materials_and_care > 0                 then fct.session_id_adj end) as double) as unique_view_materials_and_care
     , cast(count(distinct case when fct.count_collapse_product_information > 0            then fct.session_id_adj end) as double) as unique_collapse_product_information
     , cast(count(distinct case when fct.count_collapse_fit_and_measurements > 0           then fct.session_id_adj end) as double) as unique_collapse_fit_and_measurements
     , cast(count(distinct case when fct.count_collapse_materials_and_care > 0             then fct.session_id_adj end) as double) as unique_collapse_materials_and_care
     , cast(count(distinct case when fct.count_expand_product_information > 0              then fct.session_id_adj end) as double) as unique_expand_product_information
     , cast(count(distinct case when fct.count_expand_fit_and_measurements > 0             then fct.session_id_adj end) as double) as unique_expand_fit_and_measurements
     , cast(count(distinct case when fct.count_expand_materials_and_care > 0               then fct.session_id_adj end) as double) as unique_expand_materials_and_care
     , cast(count(distinct case when fct.count_copy_voucher_code_from_banner_pdp > 0       then fct.session_id_adj end) as double) as unique_copy_voucher_code_from_banner_pdp
     , cast(count(distinct case when fct.count_purchase > 0                                then fct.session_id_adj end) as double) as unique_purchase
	 --
	 , sum(o.count_items_ordered) as count_items_ordered
	 , sum(o.count_items_returned) as count_items_returned
	 , sum(o.count_items_sold) as count_items_sold
	 --
	 , sum(o.count_items_sold_prediction) as count_items_sold_prediction
	 , sum(o.count_items_returned_prediction) as count_items_returned_prediction
	 --
	 , sum(o.count_items_returned_anticipated) as count_items_returned_anticipated
     --
	 , sum(o.amt_nmv_anticipated) as amt_nmv_anticipated
	 --
from {{ ref("fct_session_item") }} fct
--
left join dim_sessions dim 
on fct.event_date = dim.event_date
and fct.session_id = dim.session_id
--
left join orders o
on fct.event_date = o.order_date 
and fct.session_id = o.session_id 
and fct.product_id = o.product_id
and (
     coalesce(fct.product_color_code,'999') = coalesce(o.product_color_code,'999') -- the coalesce is to force join the engagement events from '/cart.htm' where we currently don't track this parameter
     or 
     fct.product_color_code = o.sap_style_id_with_cv_fallback
    )
--
where fct.event_date = date( {{ date_43 }} )
or fct.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10--,11--,12,13,14,15--,16
