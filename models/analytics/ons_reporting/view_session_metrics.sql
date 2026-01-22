{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level9","bq","once","many"],
	    on_schema_change='append_new_columns',
    )
}}



-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}
{% set date_43 = var("start_dt_43") %}



select max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
---dimensions-----
     , 'GA4' as ga_source
     , dim.event_date
     , dim.application_environment
     , lower(dim.application_country) as application_country --app_country
     , dim.geo_country --country
     , dim.user_registration_channel--user_reg_channel
     , dim.user_registration_source_acquisition--userRegistrationSource_acquisition
     , dim.user_club--useclub
     , case when dim.user_days_since_registration is null then 'e) n/a'
            when dim.user_days_since_registration <= 7   then 'a) 0-7'
            when dim.user_days_since_registration <= 30  then 'b) 8-30'
            when dim.user_days_since_registration <= 180 then 'c) 31-180'
            when dim.user_days_since_registration > 180  then 'd) >180'
       end as user_days_since_registration_group--userDaysSinceRegistration
     , dim.application_version--app_version
     --, platform (remove)
     , dim.device_category
     , dim.device_language--language
     , lower(dim.application_language) as application_language--new dimesnion added
     , dim.browser
     , dim.browser_version
     , dim.operating_system
     , dim.operating_system_version
     , dim.traffic_source
     , dim.traffic_medium
     , regexp_replace(dim.traffic_campaign,'%(25)*3a', ':') as traffic_campaign
     , dim.traffic_source_attributed
     , dim.traffic_medium_attributed
     , regexp_replace(dim.traffic_campaign_attributed,'%(25)*3a', ':') as traffic_campaign_attributed
---metrics-------------
     , with_checkout_express--checkout_express
     , with_checkout_coupon--checkout_coupon
     , cast(count(distinct dim.session_id_adj)as double) as sessions
     , cast(count(distinct case when is_loggedin then dim.session_id_adj end)as double) as sessions_loggedin
     , cast(count(distinct dim.user_id)as double) as users
     , cast(sum(count_session_start_events)as double) as count_session_start_events --session_start_events
     , cast(count(distinct case when count_session_start_events>0 then dim.session_id_adj end)as double) as sessions_w_session_start-- sessions_w_sessionstart
     , cast(count(distinct case when count_addtocarts>0 then dim.session_id_adj end )as double) as sessions_w_a2c
     , cast(count(distinct case when count_productclicks>0 then dim.session_id_adj end)as double) as sessions_w_productclick
     , cast(count(distinct case when count_view_cart_events>0 then dim.session_id_adj end)as double) as sessions_w_view_cart
     , cast(count(distinct case when count_view_shipping_events>0 then dim.session_id_adj end)as double) as sessions_w_view_shipping
     , cast(count(distinct case when count_view_billing_events>0 then dim.session_id_adj end)as double) as sessions_w_view_billing
     , cast(count(distinct case when count_view_payment_events>0 then dim.session_id_adj end)as double) as sessions_w_view_payment
     , cast(count(distinct case when count_view_summary_events>0 then dim.session_id_adj end)as double) as sessions_w_view_summary
     , cast(count(distinct case when count_click_purchase_events>0 then dim.session_id_adj end)as double) as sessions_w_click_purchase
     , cast(count(distinct case when count_purchase_events>0 then dim.session_id_adj end)as double) as sessions_w_purchase
     , cast(sum(amt_transaction_value)as double) as ga_amt_transaction_value--transactionvalue
     , cast(sum(count_productclicks)as double) as count_productclicks --productclick_events
     , cast(sum(count_addtocarts)as double) as count_addtocarts --addtocart_events
     , cast(sum(count_addtowishlists)as double) as count_addtowishlists --addtowishlist_events
     , cast(sum(count_campaignclicks) + sum(count_luxurycampaignclicks)as double) as count_storiesclicks--campaignclick_events
     , cast(count(distinct case when count_home_views>0 then dim.session_id_adj end)as double) as sessions_w_home_pageview --sessions_home
     , cast(count(distinct case when count_stories_views>0 then dim.session_id_adj end)as double) as sessions_w_storieslist_pageview--sessions_PL_Campaign
     , cast(count(distinct case when count_category_views>0 then dim.session_id_adj end)as double) as sessions_w_categorylist_pageview--sessions_PL_Category
     , cast(count(distinct case when count_search_views>0 then dim.session_id_adj end)as double) as sessions_w_searchlist_pageview--sessions_PL_Search
     , cast(count(distinct case when count_designer_views>0 then dim.session_id_adj end)as double) as sessions_w_designerlist_pageview--sessions_PL_Design
     , cast(count(distinct case when count_wishlist_views>0 then dim.session_id_adj end)as double) as sessions_w_wishlist_pageview--sessions_PL_Wishlist
     , cast(count(distinct case when count_cart_views>0 or count_view_cart_events>0 then dim.session_id_adj end)as double) as sessions_w_cart_pageview--sessions_cart
     , cast(count(distinct case when count_diamond_views>0 then dim.session_id_adj end)as double) as sessions_w_diamondlist_pageview     
     , cast(sum(count_stories_views)as double) as count_storieslist_pageviews--views_PL_Campaign
     , cast(sum(count_category_views)as double) as count_categorylist_pageviews--views_PL_Category
     , cast(sum(count_search_views)as double) as count_searchlist_pageviews--views_PL_Search
     , cast(sum(count_designer_views)as double) as count_designerlist_pageviews--views_PL_Design
     , cast(sum(count_wishlist_views)as double) as count_wishlist_pageviews--views_PL_Wishlist
     , cast(sum(count_diamond_views)as double) as count_diamondlist_pageviews
     , cast(count(distinct case when count_productclicks_stories>0 and count_impressions_stories>0 then dim.session_id_adj end)as double) as sessions_w_storieslist_to_pdp--sessions_PL_Campaign_to_PDP
     , cast(count(distinct case when count_productclicks_search>0 and count_impressions_search>0 then dim.session_id_adj end) as double) as sessions_w_searchlist_to_pdp--sessions_PL_Search_to_PDP
     , cast(count(distinct case when count_productclicks_category>0 and count_impressions_category>0 then dim.session_id_adj end)as double) as sessions_w_categorylist_to_pdp--sessions_PL_Category_to_PDP
     , cast(count(distinct case when count_productclicks_designer>0 and count_impressions_designers>0 then dim.session_id_adj end)as double) as sessions_w_designerlist_to_pdp--sessions_PL_Design_to_PDP
     , cast(count(distinct case when count_productclicks_diamond>0 and count_impressions_diamond>0 then dim.session_id_adj end)as double) as sessions_w_diamondlist_to_pdp
     , cast(count(distinct case when with_purchase_w_coupon then dim.session_id_adj end)as double) as sessions_w_purchase_coupon
     , cast(count(distinct case when count_recommendation_views>0 then dim.session_id_adj end)as double) as sessions_w_invitation_page
     , cast(count(distinct case when count_invitations_sent>0 then dim.session_id_adj end)as double) as sessions_w_invitation_sent
     , cast(count(distinct case when count_impressions_stories >0
                    or count_impressions_category >0
                    or count_impressions_search >0
                    or count_impressions_designers>0 
               then dim.session_id_adj end)as double) as sessions_w_list_impressions --sessions_PL_Overall
     , cast(count(distinct case when (count_impressions_stories >0 and count_productclicks_stories>0)
                    or (count_impressions_category >0 and count_productclicks_category>0)
                    or (count_impressions_search >0 and count_productclicks_search>0)
                    or (count_impressions_designers>0 and count_productclicks_designer>0)
               then dim.session_id_adj end)as double) as sessions_w_plp_to_pdp --sessions_PL_Overall_to_PDP
     , cast(count(distinct case when count_addtowishlists_plp>0 then dim.session_id_adj end)as double) as sessions_w_a2w_to_plp--sessions_w_a2w_pl
     , cast(sum(count_addtowishlists_plp)as double) as count_a2w_to_plp -- addtowishlist_events_pl
     , cast(count(distinct case when with_exit_home then dim.session_id_adj end)as double) as sessions_exit_home
     , cast(count(distinct case when with_exit_plp_campaign then dim.session_id_adj end)as double) as sessions_exit_storieslist--sessions_exit_PL_Campaign
     , cast(count(distinct case when with_exit_plp_category then dim.session_id_adj end) as double) as sessions_exit_categorylist--sessions_exit_PL_Category
     , cast(count(distinct case when with_exit_plp_search then dim.session_id_adj end)as double) as sessions_exit_searchlist--sessions_exit_PL_Search
     , cast(count(distinct case when with_exit_plp_designer then dim.session_id_adj end)as double) as sessions_exit_designerlist--sessions_exit_PL_Design
     , cast(count(distinct case when with_exit_wishlist then dim.session_id_adj end)as double) as sessions_exit_wishlist--sessions_exit_Wishlist
     , cast(count(distinct case when with_exit_pdp then dim.session_id_adj end)as double) as sessions_exit_pdp--sessions_exit_PDP
     , cast(count(distinct case when with_exit_cart then dim.session_id_adj end)as double) as sessions_exit_cart--sessions_exit_Cart
     , cast(count(distinct case when count_addtocarts_cart>0 then dim.session_id_adj end)as double) as sessions_w_a2c_to_cart--sessions_w_a2c_cart
     , cast(count(distinct case when count_addtowishlists_cart>0 then dim.session_id_adj end)as double) as sessions_w_a2w_to_cart--sessions_w_a2w_cart
     , cast(count(distinct case when count_removefromcarts>0 then dim.session_id_adj end)as double) as sessions_w_removefromcart
     , cast(count(distinct case when count_empty_cart_views>0 then dim.session_id_adj end)as double) as sessions_w_emptycartview
     , cast(count(distinct case when count_productviews>0 then dim.session_id_adj end)as double) as sessions_w_productview
     , cast(sum(count_productviews)as double) as count_productviews --productview_events
     , cast(count(distinct case when count_campaignclicks>0 or count_luxurycampaignclicks>0 then dim.session_id_adj end)as double) as sessions_w_storiesclick
     , cast(count(distinct case when with_homeonly then dim.session_id_adj end)as double) as sessions_w_homeonly
     , cast(count(distinct case when with_home_to_stories_click then dim.session_id_adj end)as double) as sessions_w_home_to_stories--sessions_w_hometocampaign
     , cast(count(distinct case when with_home_to_category_click then dim.session_id_adj end)as double) as sessions_w_home_to_category--sessions_w_hometocategory
     , cast(count(distinct case when with_home_to_search_click then dim.session_id_adj end)as double) as sessions_w_home_to_search--sessions_w_hometosearch
     , cast(count(distinct case when with_home_to_designer_click then dim.session_id_adj end)as double) as sessions_w_home_to_designer--sessions_w_hometodesigner
     , cast(count(distinct case when count_entrance_views>0 then dim.session_id_adj end)as double) as sessions_w_entrance
     , cast(count(distinct case when with_entrance_and_home then dim.session_id_adj end)as double) as sessions_w_entrance_and_home
     , cast(count(distinct case when count_addtowishlists>0 then dim.session_id_adj end)as double) as sessions_w_a2w
     , cast(count(distinct case when count_redeem_voucher_errors>0 then dim.session_id_adj end)as double) as sessions_w_redeem_voucher_error
     , cast(count(distinct case when count_redeem_voucher_errors>0 and count_view_cart_events>0 then dim.session_id_adj end)as double) as sessions_w_view_cart_and_redeem_voucher_error
     , cast(count(distinct case when count_home_views>0 and count_productclicks_home>0 then dim.session_id_adj end)as double) as sessions_w_home_to_pdp--sessions_w_hometopdp
     , cast(count(distinct case when count_homefeed_element_views>0 then dim.session_id_adj end)as double) as sessions_w_homefeed_element_view
     , cast(count(distinct case when count_homefeed_element_clicks>0 then dim.session_id_adj end)as double) as sessions_w_homefeed_element_click
     , cast(sum(count_addtowishlists_cart)as double) as count_addtowishlist_to_cart--addtowishlist_events_cart
     , cast(count(distinct case when count_addtowishlists_pdp>0 then dim.session_id_adj end)as double) as sessions_w_a2w_to_pdp-- sessions_w_addtowishlist_pdp
     , cast(sum(count_addtowishlists_pdp)as double) as count_addtowishlists_to_pdp--addtowishlist_events_pdp
     , cast(count(distinct case when count_apply_filters>0 then dim.session_id_adj end)as double) as sessions_w_apply_filter
     , cast(sum(count_apply_filters)as double) as count_apply_filters--apply_filter_events
     , cast(sum(case when count_apply_filters>0 then unique_itemid_view end)as double) as unique_itemid_view_w_apply_filter_session--products_w_apply_filter_session
     , cast(sum(case when (count_apply_filters=0 or count_apply_filters is null) then unique_itemid_view end)as double) as unique_itemid_view_wo_apply_filter_session--products_wo_apply_filter_session
     , cast(count(distinct case when with_apply_filter_productclick then dim.session_id_adj end)as double) as sessions_w_apply_filter_and_productclick --sessions_w_apply_filter_productclick
     , cast(count(distinct case when with_apply_filter_a2c then dim.session_id_adj end)as double) as sessions_w_apply_filter_and_a2c--sessions_w_apply_filter_a2c
     , cast(count(distinct case when with_apply_filter_a2w then dim.session_id_adj end)as double) as sessions_w_apply_filter_and_a2w--sessions_w_apply_filter_a2w
     , cast(count(distinct case when with_apply_filter_purchase then dim.session_id_adj end)as double) as sessions_w_apply_filter_and_purchase--sessions_w_apply_filter_purchase
     , cast(count(distinct case when wo_apply_filter_productclick then dim.session_id_adj end)as double) as sessions_wo_apply_filter_and_productclick--sessions_wo_apply_filter_productclick
     , cast(count(distinct case when wo_apply_filter_a2c then dim.session_id_adj end)as double) as sessions_wo_apply_filter_and_a2c--sessions_wo_apply_filter_a2c
     , cast(count(distinct case when wo_apply_filter_a2w then dim.session_id_adj end)as double) as sessions_wo_apply_filter_and_a2w--sessions_wo_apply_filter_a2w
     , cast(count(distinct case when wo_apply_filter_purchase then dim.session_id_adj end)as double) as sessions_wo_apply_filter_and_purchase--sessions_wo_apply_filter_purchase
     , cast(count(distinct case when count_addtocarts_wishlist>0 then dim.session_id_adj end)as double) as sessions_w_a2c_to_wishlist--sessions_w_a2c_wishlist
     ---new metrics added
     , cast(count(distinct case when count_addtocarts_pdp>0 then dim.session_id_adj end)as double) as sessions_w_a2c_to_pdp
     , cast(sum(amt_nmv_before_return)as double) as amt_nmv_before_return
     , cast(sum(amt_pc_1_reported_anticipated)as double) as amt_pc_1_anticipated
     , cast(sum(qty_items_sold)as double) as qty_items_sold
     , cast(sum(amt_nmv_anticipated)as double) as amt_nmv_anticipated
     , cast(sum(amt_discount)as double) as amt_discount
     , cast(sum(amt_gmv_at_rrp)as double) as amt_gmv_at_rrp
     , cast(sum(amt_purchasing_costs_net_before_return)as double) as amt_purchasing_costs_net_before_return
     , cast(sum(amt_gmv)as double) as amt_gmv
     , cast(sum(amt_gmv_before_return)as double) as amt_gmv_before_return
     , cast(sum(amt_nmv)as double) as amt_nmv
     , cast(sum(unique_list_impressions_wo_wishlist)as double) as unique_list_impressions_wo_wishlist
     , cast(sum(unique_list_clicks)as double) as unique_list_clicks
     , cast(sum(unique_list_addtocarts)as double) as unique_list_addtocarts
     , cast(sum(unique_list_addtowishlists)as double) as unique_list_addtowishlists
     , cast(sum(unique_list_transactions)as double) as unique_list_transactions
     , cast(sum(count_open_sizeselector)as double) as count_open_sizeselector
     , cast(sum(count_select_sizeselector)as double) as count_select_sizeselector
     , cast(sum(unique_itemid_view)as double) as unique_itemid_view
     , cast(sum(amt_pc_2_reported_anticipated)as double) as amt_pc_2_anticipated
     , cast(sum(unique_storiesclick) as double) as unique_storiesclick
     , cast(count(distinct case when count_diamond_article_seeall_clicks>0 or count_diamond_article_slider_productclicks>0 then dim.session_id_adj end) as double) as sessions_w_diamond_article_slider_click
     , cast(count(distinct case when count_diamond_article_seeall_clicks>0 or count_diamond_article_slider_productclicks>0 or count_diamond_views>0 then dim.session_id_adj end) as double) as sessions_w_diamond_article_interation

     , cast(sum(date_diff('second', dim.start_timestamp_utc, dim.last_timestamp_utc)) as double) as total_session_time_seconds

     --new home slider metrics
     , cast(count(distinct case when count_favouritedesignerslider_views>0 then dim.session_id_adj end) as double) as sessions_w_favouritedesignerslider_view
     , cast(count(distinct case when count_favouritedesignerslider_clicks>0 then dim.session_id_adj end) as double) as sessions_w_favouritedesignerslider_click
     , cast(count(distinct case when count_wishlisthotarticleslider_views>0 then dim.session_id_adj end) as double) as sessions_w_wishlisthotarticleslider_view
     , cast(count(distinct case when count_wishlisthotarticleslider_clicks>0 then dim.session_id_adj end) as double) as sessions_w_wishlisthotarticleslider_click
     , cast(count(distinct case when count_continuebrowsingslider_views>0 then dim.session_id_adj end) as double) as sessions_w_continuebrowsingslider_view
     , cast(count(distinct case when count_continuebrowsingslider_clicks>0 then dim.session_id_adj end) as double) as sessions_w_continuebrowsingslider_click

     --loyalty metrics
     , cast(count(distinct case when count_loyalty_program_views>0 then dim.session_id_adj end) as double) as sessions_w_loyalty_program_view
     , cast(count(distinct case when count_points_history_views>0 then dim.session_id_adj end ) as double) as sessions_w_points_history_view
     , cast(sum(count_clicks_on_collect_option) as double) as count_clicks_on_collect_option
     
from {{ ref('dim_user_session') }} dim

left join  {{ ref('fct_user_session') }} fct
on dim.session_id_adj = fct.session_id_adj
and dim.event_date = fct.event_date
and (dim.event_date = date( {{ date_43 }} ) or dim.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
and (fct.event_date = date( {{ date_43 }} ) or fct.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
--
where (dim.event_date = date( {{ date_43 }} ) or dim.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
and (fct.event_date = date( {{ date_43 }} ) or fct.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
--
group by 2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26