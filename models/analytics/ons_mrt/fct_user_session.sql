{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level8","once","many"],
	    on_schema_change='append_new_columns',
    )
}}



-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}
{% set date_43 = var("start_dt_43") %}



-- aggregated infos on session level and count for specific events
with base as (
select MAX(data_source_) AS data_source_
     , MIN(event_date) AS event_date

     , session_id_adj
     , MAX(user_id) AS user_id

     --, MIN(first_timestamp_session_start_utc) AS start_timestamp_utc
     --, MAX(last_timestamp_session_start_utc) AS last_timestamp_utc
     , SUM(count_session_start_events) AS count_session_start_events
     , SUM(count_registration_events) AS count_registration_events
     , SUM(count_registration_started_events) AS count_registration_started_events
     , SUM(count_registration_success_events) AS count_registration_success_events
     , SUM(count_registration_forbidden_referrer_events) AS count_registration_forbidden_referrer_events

     , SUM(count_entrance_views) AS count_entrance_views
     , SUM(count_forgot_password_views) AS count_forgot_password_views
     , SUM(count_click_login_events) AS count_click_login_events
     , SUM(count_successful_login_events) AS count_successful_login_events
     , SUM(count_campaignviews) AS count_campaignviews
     , SUM(count_campaignclicks) AS count_campaignclicks
     , SUM(count_luxurycampaignviews) AS count_luxurycampaignviews
     , SUM(count_luxurycampaignclicks) AS count_luxurycampaignclicks
     , SUM(count_categoryicon_views) AS count_categoryicon_views
     , SUM(count_categoryicon_clicks) AS count_categoryicon_clicks
     , SUM(count_luxurydesignerbanner_views) AS count_luxurydesignerbanner_views
     , SUM(count_luxurydesignerbanner_clicks) AS count_luxurydesignerbanner_clicks
     , SUM(count_designerslider_views) AS count_designerslider_views
     , SUM(count_designerslider_clicks) AS count_designerslider_clicks
     , MAX(with_home_to_stories_click) AS with_home_to_stories_click
     , MAX(with_home_to_category_click) AS with_home_to_category_click
     , MAX(with_home_to_search_click) AS with_home_to_search_click
     , MAX(with_home_to_designer_click) AS with_home_to_designer_click
     , MAX(with_home_to_search_screen_click) AS with_home_to_search_screen_click
     , MAX(with_home_to_luxurydesigner_screen_click) AS with_home_to_luxurydesigner_screen_click
     , MAX(with_home_to_luxurylanding_click) AS with_home_to_luxurylanding_click
     , MAX(with_homeonly) AS with_homeonly
     , SUM(count_add_favourite_designer_events) AS count_add_favourite_designer_events
     , SUM(count_remove_favourite_designer_events) AS count_remove_favourite_designer_events
     , SUM(count_recommendation_views) AS count_recommendation_views
     , SUM(count_invitations_sent) AS count_invitations_sent
     , SUM(count_addtocarts) AS count_addtocarts
     , SUM(count_addtocarts_cart) AS count_addtocarts_cart
     , SUM(count_addtocarts_wishlist) AS count_addtocarts_wishlist
     , SUM(count_addtocarts_pdp) AS count_addtocarts_pdp
     , SUM(count_removefromcarts) AS count_removefromcarts
     , SUM(count_addtowishlists) AS count_addtowishlists
     , SUM(count_addtowishlists_plp) AS count_addtowishlists_plp
     , SUM(count_addtowishlists_pdp) AS count_addtowishlists_pdp
     , SUM(count_addtowishlists_cart) AS count_addtowishlists_cart
     , SUM(count_impressions) AS count_impressions
     , SUM(count_impressions_home) AS count_impressions_home
     , SUM(count_impressions_stories) AS count_impressions_stories
     , SUM(count_impressions_category) AS count_impressions_category
     , SUM(count_impressions_search) AS count_impressions_search
     , SUM(count_impressions_designers) AS count_impressions_designers
     , SUM(count_impressions_diamond) AS count_impressions_diamond
     , SUM(count_productclicks) AS count_productclicks
     , SUM(count_productclicks_home) AS count_productclicks_home
     , SUM(count_productclicks_stories) AS count_productclicks_stories
     , SUM(count_productclicks_category) AS count_productclicks_category
     , SUM(count_productclicks_search) AS count_productclicks_search
     , SUM(count_productclicks_designer) AS count_productclicks_designer
     , SUM(count_productclicks_diamond) AS count_productclicks_diamond
     , SUM(count_apply_filters) AS count_apply_filters
     , SUM(unique_productclicks_w_active_filter) AS unique_productclicks_w_active_filter
     , SUM(unique_productclicks_wo_active_filter) AS unique_productclicks_wo_active_filter
     , SUM(count_productviews) AS count_productviews
     , SUM(unique_itemid_view) AS unique_itemid_view
     , SUM(count_screen_views) AS count_screen_views
     , SUM(count_page_views) AS count_page_views
     , SUM(count_home_views) AS count_home_views
     , SUM(count_stories_views) AS count_stories_views
     , SUM(count_category_views) AS count_category_views
     , SUM(count_search_views) AS count_search_views
     , SUM(count_designer_views) AS count_designer_views
     , SUM(count_pdp_views) AS count_pdp_views
     , SUM(count_wishlist_views) AS count_wishlist_views
     , SUM(count_cart_views) AS count_cart_views
     , SUM(count_checkout_views) AS count_checkout_views
     , SUM(count_diamond_views) AS count_diamond_views
     , MAX(with_exit_home) AS with_exit_home
     , MAX(with_exit_plp_campaign) AS with_exit_plp_campaign
     , MAX(with_exit_plp_category) AS with_exit_plp_category
     , MAX(with_exit_plp_search) AS with_exit_plp_search
     , MAX(with_exit_plp_designer) AS with_exit_plp_designer
     , MAX(with_exit_wishlist) AS with_exit_wishlist
     , MAX(with_exit_pdp) AS with_exit_pdp
     , MAX(with_exit_cart) AS with_exit_cart
     , SUM(count_view_cart_events) AS count_view_cart_events
     , SUM(count_view_shipping_events) AS count_view_shipping_events
     , SUM(count_view_billing_events) AS count_view_billing_events
     , SUM(count_view_payment_events) AS count_view_payment_events
     , SUM(count_view_summary_events) AS count_view_summary_events
     , SUM(count_click_purchase_events) AS count_click_purchase_events
     , SUM(count_purchase_events) AS count_purchase_events
     , SUM(count_transactions) AS count_transactions
     , SUM(amt_transaction_value) AS amt_transaction_value
     , SUM(count_empty_cart_views) AS count_empty_cart_views
     , MAX(with_checkout_express) AS with_checkout_express
     , MAX(with_checkout_coupon) AS with_checkout_coupon
     , MAX(with_purchase_w_coupon) AS with_purchase_w_coupon
     , SUM(count_redeem_voucher_errors) AS count_redeem_voucher_errors
     , SUM(unique_list_impressions) AS unique_list_impressions
     , SUM(unique_list_impressions_stories) AS unique_list_impressions_stories
     , SUM(unique_list_impressions_designers) AS unique_list_impressions_designers
     , SUM(unique_list_impressions_search) AS unique_list_impressions_search
     , SUM(unique_list_impressions_category) AS unique_list_impressions_category
     , SUM(unique_list_impressions_diamond) AS unique_list_impressions_diamond
     , SUM(unique_list_itemid_impressions) AS unique_list_itemid_impressions
     , SUM(unique_list_itemid_impressions_stories) AS unique_list_itemid_impressions_stories
     , SUM(unique_list_itemid_impressions_designers) AS unique_list_itemid_impressions_designers
     , SUM(unique_list_itemid_impressions_search) AS unique_list_itemid_impressions_search
     , SUM(unique_list_itemid_impressions_category) AS unique_list_itemid_impressions_category
     , SUM(unique_list_itemid_impressions_diamond) AS unique_list_itemid_impressions_diamond
     , SUM(unique_list_itemid_index_impressions) AS unique_list_itemid_index_impressions
     , SUM(unique_list_itemid_index_impressions_stories) AS unique_list_itemid_index_impressions_stories
     , SUM(unique_list_itemid_index_impressions_designers) AS unique_list_itemid_index_impressions_designers
     , SUM(unique_list_itemid_index_impressions_search) AS unique_list_itemid_index_impressions_search
     , SUM(unique_list_itemid_index_impressions_category) AS unique_list_itemid_index_impressions_category
     , SUM(unique_list_itemid_index_impressions_diamond) AS unique_list_itemid_index_impressions_diamond
     , MAX(with_entrance_and_home) AS with_entrance_and_home
     , SUM(unique_storiesclick) AS unique_storiesclick
     , sum(count_click_filter_group) as count_click_filter_group
     , sum(count_click_filter_size) as count_click_filter_size
     , sum(count_click_filter_designer) as count_click_filter_designer
     , sum(count_apply_filter_size) as count_apply_filter_size
     , sum(count_apply_filter_designer) as count_apply_filter_designer
     , sum(count_diamond_article_seeall_clicks) as count_diamond_article_seeall_clicks
     , sum(count_diamond_article_slider_productclicks) as count_diamond_article_slider_productclicks
     , sum(count_loyalty_program_views) as count_loyalty_program_views
     , sum(count_points_history_views) as count_points_history_views
     , sum(count_clicks_on_collect_option) as count_clicks_on_collect_option

from {{ ref('fct_ga_sessions') }} --iceberg.ons_analytics_stg.fct_ga_sessions 
where event_date = date( {{ date_43 }} ) 
or event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 3
)


, home_ctr as (
select session_id
     , event_date
     , sum(campaign_viewed) as count_homefeed_element_views
     , sum(campaign_clicked) as count_homefeed_element_clicks
     , sum(case when lower(creative_name) like 'favouritedesignerseeall' or lower(creative_name) like 'favourite%designer%new%in' then campaign_viewed else 0 end) as count_favouritedesignerslider_views
     , sum(case when lower(creative_name) like 'favouritedesignerseeall' or lower(creative_name) like 'favourite%designer%new%in' then campaign_clicked else 0 end) as count_favouritedesignerslider_clicks
     , sum(case when lower(creative_name) like 'wl low stock' or lower(creative_name) like 'wl price drop' or lower(creative_name) like 'wl promotion' then campaign_viewed else 0 end) as count_wishlisthotarticleslider_views
     , sum(case when lower(creative_name) like 'wl low stock' or lower(creative_name) like 'wl price drop' or lower(creative_name) like 'wl promotion' then campaign_clicked else 0 end) as count_wishlisthotarticleslider_clicks
     , sum(case when lower(creative_name) like '%continue browsing%'  or lower(creative_name) = 'continuebrowsingseeall' then campaign_viewed else 0 end) as count_continuebrowsingslider_views
     , sum(case when lower(creative_name) like '%continue browsing%'  or lower(creative_name) = 'continuebrowsingseeall' then campaign_clicked else 0 end) as count_continuebrowsingslider_clicks
from {{ ref('fct_homefeed_attribution_sessionlevel') }}-- iceberg.ons_analytics_mrt.fct_homefeed_attribution_sessionlevel
where is_feed_element
and (event_date = date( {{ date_43 }} ) or event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
group by 1,2
)


-- LIST DATA - GA4
, list_data as (
select event_date
     , session_id_adj
     , item_list_type as item_list_grp
     , count(distinct concat(item_list_name, cast(is_luxury as varchar))) as unique_list_impressions
     , count(distinct case when count_clicks>0 then concat(item_list_name, cast(is_luxury as varchar)) end) as unique_list_clicks
     , count(distinct case when count_addtocarts>0 then concat(item_list_name, cast(is_luxury as varchar)) end) as unique_list_addtocarts
     , count(distinct case when count_addtowishlists >0  then concat(item_list_name, cast(is_luxury as varchar)) end) as unique_list_addtowishlists
     , count(distinct case when count_transactions >0 then concat(item_list_name, cast(is_luxury as varchar)) end) as unique_list_transactions
from  {{ ref('fct_item_list_metrics') }}--bigquery.ga4_staging.ga4_productlist_metrics_raw
where event_date = date( {{ date_43 }} ) 
or event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3
)


-- aggregate the list data to session level
, list_data_agg as (
select event_date
     , session_id_adj
     -- total view-to-* metrics
     , sum(unique_list_impressions) as unique_list_impressions_wo_wishlist
     , sum(unique_list_clicks) as unique_list_clicks
     , sum(unique_list_addtocarts) as unique_list_addtocarts
     , sum(unique_list_addtowishlists) as unique_list_addtowishlists
     , sum(unique_list_transactions) as unique_list_transactions
     -- stories view-to-* metrics
     , sum(case when item_list_grp = 'stories list' then unique_list_impressions end) as unique_list_impressions_stories_wo_wishlist
     , sum(case when item_list_grp = 'stories list' then unique_list_clicks end) as unique_list_clicks_stories
     , sum(case when item_list_grp = 'stories list' then unique_list_addtocarts end) as unique_list_addtocarts_stories
     , sum(case when item_list_grp = 'stories list' then unique_list_addtowishlists end) as unique_list_addtowishlists_stories
     , sum(case when item_list_grp = 'stories list' then unique_list_transactions end) as unique_list_transactions_stories
     -- category view-to-* metrics
     , sum(case when item_list_grp = 'category list' then unique_list_impressions end) as unique_list_impressions_category_wo_wishlist
     , sum(case when item_list_grp = 'category list' then unique_list_clicks end) as unique_list_clicks_category
     , sum(case when item_list_grp = 'category list' then unique_list_addtocarts end) as unique_list_addtocarts_category
     , sum(case when item_list_grp = 'category list' then unique_list_addtowishlists end) as unique_list_addtowishlists_category
     , sum(case when item_list_grp = 'category list' then unique_list_transactions end) as unique_list_transactions_category
     -- designer view-to-* metrics
     , sum(case when item_list_grp = 'designer list' then unique_list_impressions end) as unique_list_impressions_designer_wo_wishlist
     , sum(case when item_list_grp = 'designer list' then unique_list_clicks end) as unique_list_clicks_designer
     , sum(case when item_list_grp = 'designer list' then unique_list_addtocarts end) as unique_list_addtocarts_designer
     , sum(case when item_list_grp = 'designer list' then unique_list_addtowishlists end) as unique_list_addtowishlists_designer
     , sum(case when item_list_grp = 'designer list' then unique_list_transactions end) as unique_list_transactions_designer
     -- search view-to-* metrics - also including 'no search results'
     , sum(case when item_list_grp = 'search list' then unique_list_impressions end) as unique_list_impressions_search_wo_wishlist
     , sum(case when item_list_grp = 'search list' then unique_list_clicks end) as unique_list_clicks_search
     , sum(case when item_list_grp = 'search list' then unique_list_addtocarts end) as unique_list_addtocarts_search
     , sum(case when item_list_grp = 'search list' then unique_list_addtowishlists end) as unique_list_addtowishlists_search
     , sum(case when item_list_grp = 'search list' then unique_list_transactions end) as unique_list_transactions_search

     -- diamond view-to-* metrics 
     , sum(case when item_list_grp = 'diamond article list' then unique_list_impressions end) as unique_list_impressions_diamond_wo_wishlist
     , sum(case when item_list_grp = 'sdiamond article list' then unique_list_clicks end) as unique_list_clicks_diamond
     , sum(case when item_list_grp = 'diamond article list' then unique_list_addtocarts end) as unique_list_addtocarts_diamond
     , sum(case when item_list_grp = 'diamond article list' then unique_list_addtowishlists end) as unique_list_addtowishlists_diamond
     , sum(case when item_list_grp = 'diamond article list' then unique_list_transactions end) as unique_list_transactions_diamond

from list_data
where item_list_grp in ('stories list', 'category list', 'designer list', 'search list', 'diamond article list')
group by 1,2
)


-- SEARCH DATA 
, search_data as (
select min(event_date) as event_date
	   , session_id_adj
     , count(distinct case when regexp_like(search_results,'(?i)^0') then concat(search_results, search_term, search_source) end) as unique_searches
     , count(distinct case when not regexp_like(search_results,'(?i)^0') then concat(search_results, search_term, search_source) end) as unique_searches_no_result
from {{ ref('ga_events_search') }} --iceberg.ons_analytics_raw.ga_events_search
where event_date = date( {{ date_43 }} ) 
or event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 2
)


-- SIZE SELECTOR DATA
, size_selector_data as (
select event_date
     , session_id
     , count(distinct case when count_open_sizeselector > 0 then concat(product_id, product_color_code) end) as count_open_sizeselector
     , count(distinct case when count_select_sizeselector > 0 then concat(product_id, product_color_code) end) as count_select_sizeselector
from {{ ref('fct_session_item') }}
where (event_date = date( {{ date_43 }} ) or event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
group by 1,2
)


, order_data as (
select session_id_adj
     , event_date
     , user_id
     , start_timestamp_utc
     , last_timestamp_utc
     , sum(amt_nmv_before_return) as amt_nmv_before_return
     , sum(amt_pc_2_reported_anticipated) as amt_pc_2_reported_anticipated
     , sum(amt_pc_1_reported_anticipated) as amt_pc_1_reported_anticipated
     , sum(qty_items_sold) as qty_items_sold
     , sum(amt_nmv_anticipated) as amt_nmv_anticipated
     , sum(amt_discount) as amt_discount
     , sum(amt_gmv_at_rrp) as amt_gmv_at_rrp
     , sum(amt_purchasing_costs_net_before_return) as amt_purchasing_costs_net_before_return
     , count(distinct order_code) as count_orders
     , sum(amt_gmv_before_return) as amt_gmv_before_return
     , sum(amt_gmv) as amt_gmv
     , sum(amt_nmv) as amt_nmv
     , sum(amt_pc_2_operative_anticipated) as amt_pc_2_operative_anticipated
     , sum(amt_pc_1_operative_anticipated) as amt_pc_1_operative_anticipated
from {{ ref('dim_user_session') }} a
left join
     {{ ref('fct_order') }} o
on a.user_id = o.ga_customer_id 
and o.order_timestamp_utc between a.start_timestamp_utc and a.last_timestamp_utc
and (order_date = date( {{ date_43 }} ) or order_date between date( {{ start_date }} ) and date( {{ end_date }} ))
group by 1,2,3,4,5
)


select distinct 
       cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.*
     , cast(b.unique_list_impressions_wo_wishlist as double) as unique_list_impressions_wo_wishlist
     , cast(b.unique_list_clicks as double) as unique_list_clicks
     , cast(b.unique_list_addtocarts as double) as unique_list_addtocarts
     , cast(b.unique_list_addtowishlists as double) as unique_list_addtowishlists
     , cast(b.unique_list_transactions as double) as unique_list_transactions
     , cast(b.unique_list_impressions_stories_wo_wishlist as double) as unique_list_impressions_stories_wo_wishlist
     , cast(b.unique_list_clicks_stories as double) as unique_list_clicks_stories
     , cast(b.unique_list_addtocarts_stories as double) as unique_list_addtocarts_stories
     , cast(b.unique_list_addtowishlists_stories as double) as unique_list_addtowishlists_stories
     , cast(b.unique_list_transactions_stories as double) as unique_list_transactions_stories
     , cast(b.unique_list_impressions_category_wo_wishlist as double) as unique_list_impressions_category_wo_wishlist
     , cast(b.unique_list_clicks_category as double) as unique_list_clicks_category
     , cast(b.unique_list_addtocarts_category as double) as unique_list_addtocarts_category
     , cast(b.unique_list_addtowishlists_category as double) as unique_list_addtowishlists_category
     , cast(b.unique_list_transactions_category as double) as unique_list_transactions_category
     , cast(b.unique_list_impressions_designer_wo_wishlist as double) as unique_list_impressions_designer_wo_wishlist
     , cast(b.unique_list_clicks_designer as double) as unique_list_clicks_designer
     , cast(b.unique_list_addtocarts_designer as double) as unique_list_addtocarts_designer
     , cast(b.unique_list_addtowishlists_designer as double) as unique_list_addtowishlists_designer
     , cast(b.unique_list_transactions_designer as double) as unique_list_transactions_designer
     , cast(b.unique_list_impressions_search_wo_wishlist as double) as unique_list_impressions_search_wo_wishlist
     , cast(b.unique_list_clicks_search as double) as unique_list_clicks_search
     , cast(b.unique_list_addtocarts_search as double) as unique_list_addtocarts_search
     , cast(b.unique_list_addtowishlists_search as double) as unique_list_addtowishlists_search
     , cast(b.unique_list_transactions_search as double) as unique_list_transactions_search
     , cast(b.unique_list_impressions_diamond_wo_wishlist as double) as unique_list_impressions_diamond_wo_wishlist
     , cast(b.unique_list_clicks_diamond as double) as unique_list_clicks_diamond
     , cast(b.unique_list_addtocarts_diamond as double) as unique_list_addtocarts_diamond
     , cast(b.unique_list_addtowishlists_diamond as double) as unique_list_addtowishlists_diamond
     , cast(b.unique_list_transactions_diamond as double) as unique_list_transactions_diamond
     , cast(c.unique_searches as double) as unique_searches
     , cast(c.unique_searches_no_result as double) as unique_searches_no_result
     , cast(d.count_open_sizeselector as double) as count_open_sizeselector
     , cast(d.count_select_sizeselector as double) as count_select_sizeselector
     , cast(h.count_homefeed_element_views as double) as count_homefeed_element_views
     , cast(h.count_homefeed_element_clicks as double) as count_homefeed_element_clicks
     , cast(o.amt_nmv_before_return as double) as amt_nmv_before_return
     , cast(o.amt_pc_2_reported_anticipated as double) as amt_pc_2_reported_anticipated
     , cast(o.amt_pc_1_reported_anticipated as double) as amt_pc_1_reported_anticipated
     , cast(o.qty_items_sold as double) as qty_items_sold
     , cast(o.amt_nmv_anticipated as double) as amt_nmv_anticipated
     , cast(o.amt_discount as double) as amt_discount
     , cast(o.amt_gmv_at_rrp as double) as amt_gmv_at_rrp
     , cast(o.amt_purchasing_costs_net_before_return as double) as amt_purchasing_costs_net_before_return

     , count_apply_filters>0 and count_productclicks >0 as with_apply_filter_productclick
     , count_apply_filters>0 and count_addtocarts >0 as with_apply_filter_a2c
     , count_apply_filters>0 and count_addtowishlists>0 as with_apply_filter_a2w
     , count_apply_filters>0 and count_purchase_events >0 as with_apply_filter_purchase

     , (count_apply_filters=0 or count_apply_filters is null) and count_productclicks >0 as wo_apply_filter_productclick
     , (count_apply_filters=0 or count_apply_filters is null) and count_addtocarts >0 as wo_apply_filter_a2c
     , (count_apply_filters=0 or count_apply_filters is null) and count_addtowishlists>0 as wo_apply_filter_a2w
     , (count_apply_filters=0 or count_apply_filters is null) and count_purchase_events >0 as wo_apply_filter_purchase

     , case when a.user_id is not null then true ELSE false end as is_loggedin

     , cast( null as double) as  total_sales_price_top20positions_viewitemlist --top_20.total_sales_price
     , cast( null as double) as unique_list_itemid_impessions_top20--top_20.unique_list_itemid_impessions_top20

     , cast(a2c.total_sales_price as double) as  total_sales_price_addtocarts
     , cast(a2c.count_addtocarts_w_sp as double) as count_addtocarts_w_sp

     , cast(o.count_orders as double) as count_orders
     , start_timestamp_utc
     , last_timestamp_utc
     , cast(o.amt_nmv as double) as amt_nmv
     , cast(o.amt_gmv as double) as amt_gmv
     , cast(o.amt_gmv_before_return as double) as amt_gmv_before_return
     , cast(o.amt_pc_2_operative_anticipated as double) as amt_pc_2_operative_anticipated
     , cast(o.amt_pc_1_operative_anticipated as double) as amt_pc_1_operative_anticipated
     ---new home product slider metrics
     , cast(h.count_favouritedesignerslider_views as double) as count_favouritedesignerslider_views
     , cast(h.count_favouritedesignerslider_clicks as double) as count_favouritedesignerslider_clicks
     , cast(h.count_wishlisthotarticleslider_views as double) as count_wishlisthotarticleslider_views
     , cast(h.count_wishlisthotarticleslider_clicks as double) as count_wishlisthotarticleslider_clicks
     , cast(h.count_continuebrowsingslider_views as double) as count_continuebrowsingslider_views
     , cast(h.count_continuebrowsingslider_clicks as double) as count_continuebrowsingslider_clicks

from base a
--
left join list_data_agg b 
    on a.session_id_adj = b.session_id_adj 
    and a.event_date = b.event_date
--
left join search_data c  
    on a.session_id_adj = c.session_id_adj 
    and a.event_date = c.event_date
--
left join size_selector_data d 
    on a.session_id_adj = d.session_id
    and a.event_date = d.event_date
--
left join home_ctr h 
    on a.session_id_adj = h.session_id 
    and a.event_date = h.event_date
--
left join order_data o
    on a.session_id_adj = o.session_id_adj
    --and a.user_id = o.user_id
    and a.event_date = o.event_date
--
left join {{ ref('dt_addtocarts_sellingprice') }} a2c
    on a.session_id_adj = a2c.session_id
    and a.event_date = a2c.event_date
