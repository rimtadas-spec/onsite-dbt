{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
	    on_schema_change='append_new_columns',
      tags=["starburst","level4","once"],
    )
}}


-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}



with base_data as (
select * 
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- aggregated infos on session level and count for specific events
, base as (
select distinct 
       event_date
     , session_id
     , session_id_adj
     , max(user_id) as user_id
     , data_source_
     --
     -- SESSION START 
     , count(case when event_name = 'session_start' then event_timestamp_utc end) as count_session_start_events
     , min(case when event_name = 'session_start' then event_timestamp_utc end) as first_timestamp_session_start_utc -- first session_start event in the session
     , max(case when event_name = 'session_start' then event_timestamp_utc end) as last_timestamp_session_start_utc  -- last session_start event in the session
     --
     -- REGISTRATION EVENTS
     , count(case when event_name like '%registration%' then event_timestamp_utc end) as count_registration_events
     , count(case when event_name in ('landing_form_registration', 'landing_registration') then event_timestamp_utc end) as count_registration_started_events
     , count(case when event_name = 'successful_user_registration' then event_timestamp_utc end) as count_registration_success_events
     --
     , count(case when event_name = 'landing_forbidden_referrer' then event_timestamp_utc end) as count_registration_forbidden_referrer_events
     --
     , array_join( array_agg( (case when event_name like 'error_registration%' then event_name end) order by event_timestamp_utc), '|') as registration_error_events
     --
     -- ADD/REMOVE CART
     , count(case when event_name = 'add_to_cart' then event_timestamp_utc end) as count_addtocarts
     --
     , count(case when event_name = 'add_to_cart' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_addtocarts_cart
     --
     , count(case when event_name = 'add_to_cart' and page_screen in ('/personal_wish_list.htm','wishlist') then event_timestamp_utc end) as count_addtocarts_wishlist
     --
     , count(case when event_name = 'remove_from_cart' then event_timestamp_utc end) as count_removefromcarts

     , count(case when event_name = 'add_to_cart' 
                and page_screen in ('product detail', '/product.htm', '/cart_success.htm')
             then event_timestamp_utc end) as count_addtocarts_pdp
	 --
     -- ADD/REMOVE WISHLIST
        -- overall a2w
     , count(case when event_name = 'add_to_wishlist' then event_timestamp_utc end) as count_addtowishlists
     --
     , count(case when event_name = 'add_to_wishlist'
                  and regexp_like(page_screen,'(?i)\/new_category\.htm|\/category\.htm|\/designer_shop_category\.htm|\/search\.htm|product list') 
                  then event_timestamp_utc
             end) as count_addtowishlists_plp
     --
     , count(case when event_name = 'add_to_wishlist' 
                      	   and regexp_like(page_screen,'(?i)\/product\.htm|product detail')
                           and not regexp_like(case when item_list_name is null then 'undefined' else item_list_name end,'(?i)you might|your recently|^cart|similar|matching|favourite designer') 
                      then event_timestamp_utc
             end) as count_addtowishlists_pdp
	 --
        -- cart a2w
     , count(case when event_name = 'add_to_wishlist' and page_screen = '/cart.htm' then event_timestamp_utc end) as count_addtowishlists_cart
	 --
     -- PRODUCT CLICKS 
     , count(case when event_name = 'select_item' then event_timestamp_utc end) as count_productclicks
     --
     , count(case when event_name = 'select_item' and page_screen in ('new', 'home','/new.htm','/home.htm') then event_timestamp_utc end) as count_productclicks_home
     --
     , count(case when event_name = 'select_item' and split_part(item_list_name,'/',2) = 'campaigns' then event_timestamp_utc end) as count_productclicks_stories
     , count(case when event_name = 'select_item' and split_part(item_list_name,'/',2) = 'designers' then event_timestamp_utc end) as count_productclicks_designer
     , count(case when event_name = 'select_item' and split_part(item_list_name,'/',2) = 'search results' then event_timestamp_utc end) as count_productclicks_search
     , count(case when event_name = 'select_item' 
     			  and coalesce(split_part(item_list_name,'/',2), split_part(item_list_name,'/',1)) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys')
     			  then event_timestamp_utc 
     		 end) as count_productclicks_category
     , count(case when event_name = 'select_item' and split_part(item_list_name,'/',2) like '%diamond%' then event_timestamp_utc end) as count_productclicks_diamond
     --
     -- PRODUCT VIEWS 
     , count(case when event_name = 'view_item' and item_id is not null then event_timestamp_utc end) as count_productviews
     , count(distinct case when event_name= 'view_item' and item_id is not null then item_id end) as unique_itemid_view
     --
     -- Campaignview and click - except luxury campaign
     , sum(case when event_name='view_promotion' and ((creative_name like '%campaign%' or promotion_id like 'campaign_%') and creative_name not like '%luxurycampaign%') then 1 else 0 end) as count_campaignviews
     , sum(case when event_name='select_promotion' and ((creative_name like '%campaign%' or promotion_id like 'campaign_%') and creative_name not like '%luxurycampaign%') then 1 else 0 end) as count_campaignclicks

     -- Luxury Campaignview and click
     , sum(case when event_name='view_promotion' and (creative_name like '%luxurycampaign%') then 1 else 0 end) as count_luxurycampaignviews
     , sum(case when event_name='select_promotion' and (creative_name like '%luxurycampaign%') then 1 else 0 end) as count_luxurycampaignclicks
     -- Category icon view and click
     , sum(case when event_name='view_promotion'   and creative_name like '%categoryicons%' then 1 else 0  end) as count_categoryicon_views
     , sum(case when event_name='select_promotion' and creative_name like '%categoryicons%' then 1 else 0  end) as count_categoryicon_clicks
     -- luxurydesignerbanner view and click
     , sum(case when event_name='view_promotion'   and creative_name like '%luxurydesignerbanner%' then 1 else 0 end) as count_luxurydesignerbanner_views
     , sum(case when event_name='select_promotion' and creative_name like '%luxurydesignerbanner%' then 1 else 0  end) as count_luxurydesignerbanner_clicks
     -- designer slider view and click
     , sum(case when event_name='view_promotion'  and (creative_name like '%designerslider%' or creative_name like '%designericons%') then 1 else 0 end) as count_designerslider_views
     , sum(case when event_name='select_promotion' and (creative_name like '%designerslider%' or creative_name like '%designericons%') then 1 else 0 end) as count_designerslider_clicks

     -- CHECKOUT
     , count(case when event_name = 'view_cart' then event_timestamp_utc end) as count_view_cart_events
     , count(case when event_name = 'view_shipping' then event_timestamp_utc end) as count_view_shipping_events
     , count(case when event_name = 'view_billing' then event_timestamp_utc end) as count_view_billing_events
     , count(case when event_name = 'view_payment' then event_timestamp_utc end) as count_view_payment_events
     , count(case when event_name = 'view_summary' then event_timestamp_utc end) as count_view_summary_events
     , count(case when event_name = 'click_purchase' then event_timestamp_utc end) as count_click_purchase_events
     , count(case when event_name = 'purchase' then event_timestamp_utc end) as count_purchase_events
     , count(case when event_name = 'purchase' then transaction_id end) as count_transactions
     , sum(case when event_name = 'purchase' then value_local end) as amt_transaction_value
     --
     , count(case when event_name = 'view_cart' and cart_qty = 0 then event_timestamp_utc end) as count_empty_cart_views
     --
     -- for the checkout express flag
     , count(distinct case when event_name in ('view_shipping', 'view_billing', 'view_payment', 'view_summary', 'click_purchase') and checkout_express = true then session_id end) as with_checkout_express
     , count(distinct case when length(coalesce(checkout_coupon,'')) > 0 then session_id end) as with_checkout_coupon
     , count(distinct case when length(coalesce(checkout_coupon,'')) > 0 and event_name = 'purchase' then session_id end) as with_purchase_w_coupon
     --
     -- PAGE / SCREEN VISITS
     , count(case when event_name = 'screen_view' then event_timestamp_utc end) as count_screen_views
     , count(case when event_name = 'page_view' then event_timestamp_utc end) as count_page_views
     --
--     , count(distinct case when page_screen = 'home' then session_id end) as session_w_home_view
     , count(case when page_screen in ('new', 'home','/new.htm','/home.htm') then event_timestamp_utc end) as count_home_views
     --
     , count(case when event_name in ('screen_view', 'page_view') and page_screen in ('campaign product list','/new_category.htm') then event_timestamp_utc end) as count_stories_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen in ('category product list', 'diamond article product list', 'diamond articles product list','/category.htm') then event_timestamp_utc end) as count_category_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen in ('search results product list','/search.htm') then event_timestamp_utc end) as count_search_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen in ('designer product list','/designer_shop_category.htm') then event_timestamp_utc end) as count_designer_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen in ('product detail','/product.htm') then event_timestamp_utc end) as count_pdp_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen in ('wishlist','/personal_wish_list.htm') then event_timestamp_utc end) as count_wishlist_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen = '/cart.htm' then event_timestamp_utc end) as count_cart_views
     , count(case when event_name in ('screen_view', 'page_view') 
     			  and page_screen in ('/choose_delivery_address.htm', '/edit_payment_address.htm', '/new_payment.htm', '/order.htm', '/orderstatus.htm')
     		 then event_timestamp_utc end) as count_checkout_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen in ('diamond article product list', 'diamond articles product list') or lower(page_full) like '%diamond%' then event_timestamp_utc end) as count_diamond_views
     --
     -- INVITATION FLOW 
     , count(case when page_screen in ('/recommendation.htm','recommendations') then event_timestamp_utc end) as count_recommendation_views
     , count(case when event_name = 'send_invitation' then event_timestamp_utc end) as count_invitations_sent
     --
     -- LOGIN EVENTS 
     , count(case when page_screen like '%entrance/index.htm%' or page_screen like '%/acquisiton/entrance%' then event_timestamp_utc end) as count_entrance_views
     , count(case when page_screen like '%forgotpassword.htm%' then event_timestamp_utc end) as count_forgot_password_views
     --
     , count(case when event_name = 'click_login' then event_timestamp_utc end) as count_click_login_events
     , count(case when event_name = 'successful_login' then event_timestamp_utc end) as count_successful_login_events
     --
     -- FAVOURITE DESIGNER
     , count(case when event_name = 'add_favourite_designer' then event_timestamp_utc end) as count_add_favourite_designer_events
     , count(case when event_name = 'remove_favourite_designer' then event_timestamp_utc end) as count_remove_favourite_designer_events
     --
     --
     -- VOUCHER ERROR
     , count(case when event_name = 'redeem_voucher_error' then event_timestamp_utc end) as count_redeem_voucher_errors
     --
     -- FILTER
     , count(case when event_name = 'apply_filter' then event_timestamp_utc end) as count_apply_filters
     , count(distinct case when event_name = 'select_item' and (active_filter is not null and active_filter != 'undefined' and active_filter not like '%object%') and item_id is not null then item_id end) as unique_productclicks_w_active_filter
     , count(distinct case when event_name = 'select_item' and (active_filter is null or active_filter = 'undefined' or active_filter like '%object%') and item_id is not null then item_id end) as unique_productclicks_wo_active_filter
     --
     , count(distinct case when event_name='select_promotion' and ( lower(creative_name) like '%campaign%' or promotion_id like 'campaign_%') then promotion_id end) as unique_storiesclick
     --
     -- calculate overall filter click events
     , count(case when event_name = 'click_filter_group' then event_timestamp_utc end) as count_click_filter_group
     -- calculate size filter (excluding my size) and designer filter click events
     , count(case when event_name = 'click_filter_group' and filter_group like '%size%' and filter_group not like '%my%' then event_timestamp_utc end) as count_click_filter_size
     , count(case when event_name = 'click_filter_group' and filter_group like '%designer%' then event_timestamp_utc end) as count_click_filter_designer
     -- calculate size filter (excluding my size) and designer filter apply events
     , count(case when event_name = 'apply_filter' and filter_group like '%size%' and filter_group not like '%my%' then event_timestamp_utc end) as count_apply_filter_size
     , count(case when event_name = 'apply_filter' and filter_group like '%designer%' then event_timestamp_utc end) as count_apply_filter_designer
     , count(case when event_name ='select_promotion' and creative_name ='diamond article seeall' then event_timestamp_utc end) as count_diamond_article_seeall_clicks
     , count(case when event_name = 'select_item' and item_list_name ='diamond article slider' then event_timestamp_utc end ) as count_diamond_article_slider_productclicks
     ---loyalty metrics
     , count(case when event_name in ('screen_view', 'page_view') and page_screen = '/loyalty_program.htm' then event_timestamp_utc end) as count_loyalty_program_views
     , count(case when event_name in ('screen_view', 'page_view') and page_screen = '/points_history.htm' then event_timestamp_utc end) as count_points_history_views
     , count(case when event_name ='click_element' and element ='collect_options' and method in ('purchase', 'invite', 'app_download') then event_timestamp_utc end) as count_clicks_on_collect_option

from base_data
group by 1,2,3,5
)


-- final table
select f.data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , f.event_date
     , f.session_id
     , f.session_id_adj
     , f.user_id
        --
     , fl.page_navigation
     , fl.session_landing_page
     , fl.session_exit_page
     --
     -- SESSION START
     , f.first_timestamp_session_start_utc
     , f.last_timestamp_session_start_utc
        --
     , cast(f.count_session_start_events as double) as count_session_start_events
     --
     -- REGISTRATION
     , cast(f.count_registration_events as double) as count_registration_events
     , cast(f.count_registration_started_events as double) as count_registration_started_events
     , cast(f.count_registration_success_events as double) as count_registration_success_events
     , cast(f.count_registration_forbidden_referrer_events as double) as count_registration_forbidden_referrer_events
     , f.registration_error_events
     --
     -- LOGIN
     , cast(f.count_entrance_views as double) as count_entrance_views
     , cast(f.count_forgot_password_views as double) as count_forgot_password_views
     , cast(f.count_click_login_events as double) as count_click_login_events
     , cast(f.count_successful_login_events as double) as count_successful_login_events
     --
     -- HOME
     , cast(f.count_campaignviews as double) as count_campaignviews
     , cast(f.count_campaignclicks as double) as count_campaignclicks
     , cast(f.count_luxurycampaignviews as double) as count_luxurycampaignviews
     , cast(f.count_luxurycampaignclicks as double) as count_luxurycampaignclicks
     , cast(f.count_categoryicon_views as double) as count_categoryicon_views
     , cast(f.count_categoryicon_clicks as double) as count_categoryicon_clicks
     , cast(f.count_luxurydesignerbanner_views as double) as count_luxurydesignerbanner_views
     , cast(f.count_luxurydesignerbanner_clicks as double) as count_luxurydesignerbanner_clicks
     , cast(f.count_designerslider_views as double) as count_designerslider_views
     , cast(f.count_designerslider_clicks as double) as count_designerslider_clicks
     --
     -- HOME CTRs
     , coalesce(regexp_like(fl.page_navigation,'home\|campaign product list|home\|home - section stories\|campaign product list|home\.htm\|\/new_category\.htm'), false ) as with_home_to_stories_click
     , coalesce(regexp_like(fl.page_navigation,'home\|category product list|home\.htm\|\/category\.htm'), false) as with_home_to_category_click
     , coalesce(regexp_like(fl.page_navigation,'home\|search results product list|home\.htm\|\/search\.htm'), false) as with_home_to_search_click
     , coalesce(regexp_like(fl.page_navigation,'home\|designer product list|home\.htm\|\/designer\.htm'), false) as with_home_to_designer_click
     , coalesce(regexp_like(fl.page_navigation,'home\|search'), false) as with_home_to_search_screen_click
     , coalesce(regexp_like(fl.page_navigation,'home\|luxury designers') , false) as with_home_to_luxurydesigner_screen_click
     , coalesce(regexp_like(fl.page_navigation,'home\|boutique landing|home\|luxury landingpage'), false) as with_home_to_luxurylanding_click
     , coalesce(count_home_views>0 and fl.page_navigation in ('new', 'home','/new.htm','/home.htm'), false) as with_homeonly
     --
     -- FAVOURITE DESIGNER
     , cast(f.count_add_favourite_designer_events as double) as count_add_favourite_designer_events
     , cast(f.count_remove_favourite_designer_events as double) as count_remove_favourite_designer_events
     --
     -- INVITATION
     , cast(f.count_recommendation_views as double) as count_recommendation_views
     , cast(f.count_invitations_sent as double) as count_invitations_sent
     --
     -- ADD/REMOVE CART
     , cast(f.count_addtocarts as double) as count_addtocarts
     , cast(f.count_addtocarts_cart as double) as count_addtocarts_cart
     , cast(f.count_addtocarts_wishlist as double) as count_addtocarts_wishlist
     , cast(f.count_removefromcarts as double) as count_removefromcarts
     , cast(f.count_addtowishlists as double) as count_addtowishlists
     , cast(f.count_addtowishlists_plp as double) as count_addtowishlists_plp
     , cast(f.count_addtowishlists_pdp as double) as count_addtowishlists_pdp
     , cast(f.count_addtowishlists_cart as double) as count_addtowishlists_cart
     --
     -- TOTAL IMPRESSIONS
     , cast(imp.count_impressions as double) as count_impressions
     , cast(imp.count_impressions_home as double) as count_impressions_home
     , cast(imp.count_impressions_stories as double) as count_impressions_stories
     , cast(imp.count_impressions_category as double) as count_impressions_category
     , cast(imp.count_impressions_search as double) as count_impressions_search
     , cast(imp.count_impressions_designers as double) as count_impressions_designers
     , cast(imp.count_impressions_diamond as double) as count_impressions_diamond
     --
     -- PRODUCT LIST CLICKS
     , cast(f.count_productclicks as double) as count_productclicks
     , cast(f.count_productclicks_home as double) as count_productclicks_home
     , cast(f.count_productclicks_stories as double) as count_productclicks_stories
     , cast(f.count_productclicks_category as double) as count_productclicks_category
     , cast(f.count_productclicks_search as double) as count_productclicks_search
     , cast(f.count_productclicks_designer as double) as count_productclicks_designer
     , cast(f.count_productclicks_diamond as double) as count_productclicks_diamond
    --  , f.count_productclicks > 0 as with_productclick
     --
     -- PRODUCT LIST CTRs
     , coalesce((imp.count_impressions_stories > 0   and f.count_productclicks_stories > 0)  or 
       (imp.count_impressions_category > 0  and f.count_productclicks_category > 0) or 
       (imp.count_impressions_search > 0    and f.count_productclicks_search > 0)   or 
       (imp.count_impressions_designers > 0 and f.count_productclicks_designer > 0), false) as with_list_to_pdp_click
     , coalesce(imp.count_impressions_stories > 0   and f.count_productclicks_stories > 0, false) as with_stories_to_pdp_click
     , coalesce(imp.count_impressions_category > 0  and f.count_productclicks_category > 0, false)  as with_category_to_pdp_click
     , coalesce(imp.count_impressions_search > 0    and f.count_productclicks_search > 0, false) as with_search_to_pdp_click
     , coalesce(imp.count_impressions_designers > 0 and f.count_productclicks_designer > 0, false)  as with_designer_to_pdp_click
     , coalesce(imp.count_impressions_diamond > 0 and f.count_productclicks_diamond > 0, false)  as with_diamond_to_pdp_click
     --
     -- FILTER
     , cast(f.count_apply_filters as double) as count_apply_filters
     , cast(f.unique_productclicks_w_active_filter as double) as unique_productclicks_w_active_filter
     , cast(f.unique_productclicks_wo_active_filter as double) as unique_productclicks_wo_active_filter
     --
     -- PRODUCT VIEW
     , cast(f.count_productviews as double) as count_productviews
     , cast(f.unique_itemid_view as double) as unique_itemid_view
     --  , f.count_productviews > 0 as with_productview
     --
     -- PAGE/SCREEN VIEWS
     , cast(f.count_screen_views as double) as count_screen_views
     , cast(f.count_page_views as double) as count_page_views
     , cast(f.count_home_views as double) as count_home_views
     , cast(f.count_stories_views as double) as count_stories_views
     , cast(f.count_category_views as double) as count_category_views
     , cast(f.count_search_views as double) as count_search_views
     , cast(f.count_designer_views as double) as count_designer_views
     , cast(f.count_pdp_views as double) as count_pdp_views
     , cast(f.count_wishlist_views as double) as count_wishlist_views
     , cast(f.count_cart_views as double) as count_cart_views
     , cast(f.count_checkout_views as double) as count_checkout_views
     , cast(f.count_diamond_views as double) as count_diamond_views

     -- Exit Pages/Screens
     , coalesce(session_exit_page in ('home', '/home.htm') , false)  as with_exit_home
     , coalesce(session_exit_page in ('campaign product list', '/new_category.htm'), false) as with_exit_plp_campaign
     , coalesce(session_exit_page in ('category product list','diamond article product list', 'diamond articles product list', '/category.htm'), false) as with_exit_plp_category
     , coalesce(session_exit_page in ('search results product list', '/search.htm'), false) as with_exit_plp_search
     , coalesce(session_exit_page in ('designer product list', '/designer_shop_category.htm'), false) as with_exit_plp_designer
     , coalesce(session_exit_page in ('wishlist', '/personal_wish_list.htm'), false) as with_exit_wishlist
     , coalesce(session_exit_page in ('product detail', '/product.htm'), false) as with_exit_pdp
     , coalesce(session_exit_page = '/cart.htm', false) as with_exit_cart

     --
     -- CHECKOUT
     , cast(f.count_view_cart_events as double) as count_view_cart_events
     , cast(f.count_view_shipping_events as double) as count_view_shipping_events
     , cast(f.count_view_billing_events as double) as count_view_billing_events
     , cast(f.count_view_payment_events as double) as count_view_payment_events
     , cast(f.count_view_summary_events as double) as count_view_summary_events
     , cast(f.count_click_purchase_events as double) as count_click_purchase_events
     , cast(f.count_purchase_events as double) as count_purchase_events
     , cast(f.count_transactions as double) as count_transactions
     , cast(f.amt_transaction_value as double) as amt_transaction_value
     , cast(f.count_empty_cart_views as double) as count_empty_cart_views
     , f.with_checkout_express > 0 as with_checkout_express
     , f.with_checkout_coupon > 0 as with_checkout_coupon
     , f.with_purchase_w_coupon > 0 as with_purchase_w_coupon
     --
     -- VOUCHER ERROR
     , cast(f.count_redeem_voucher_errors as double) as count_redeem_voucher_errors


     ---UNIQUE PRODUCTLIST IMPRESSIONS
     , cast(imp.unique_list_impressions as double) as unique_list_impressions
     , cast(imp.unique_list_impressions_stories as double) as unique_list_impressions_stories
     , cast(imp.unique_list_impressions_designers as double) as unique_list_impressions_designers
     , cast(imp.unique_list_impressions_search as double) as unique_list_impressions_search
     , cast(imp.unique_list_impressions_category as double) as unique_list_impressions_category
     , cast(imp.unique_list_impressions_diamond as double) as unique_list_impressions_diamond

     --UNIQUE PRODUCTLIST ITEMID IMPRESSIONS
     , cast(imp.unique_list_itemid_impressions as double) as unique_list_itemid_impressions
     , cast(imp.unique_list_itemid_impressions_stories as double) as unique_list_itemid_impressions_stories
     , cast(imp.unique_list_itemid_impressions_designers as double) as unique_list_itemid_impressions_designers
     , cast(imp.unique_list_itemid_impressions_search as double) as unique_list_itemid_impressions_search
     , cast(imp.unique_list_itemid_impressions_category as double) as unique_list_itemid_impressions_category
     , cast(imp.unique_list_itemid_impressions_diamond as double) as unique_list_itemid_impressions_diamond

     --UNIQUE PRODUCTLIST ITEMID & INDEX IMPRESSIONS
     , cast(imp.unique_list_itemid_index_impressions as double) as unique_list_itemid_index_impressions
     , cast(imp.unique_list_itemid_index_impressions_stories as double) as unique_list_itemid_index_impressions_stories
     , cast(imp.unique_list_itemid_index_impressions_designers as double) as unique_list_itemid_index_impressions_designers
     , cast(imp.unique_list_itemid_index_impressions_search as double) as unique_list_itemid_index_impressions_search
     , cast(imp.unique_list_itemid_index_impressions_category as double) as unique_list_itemid_index_impressions_category
     , cast(imp.unique_list_itemid_index_impressions_diamond as double) as unique_list_itemid_index_impressions_diamond

     , cast(f.count_addtocarts_pdp as double) as count_addtocarts_pdp
     , (lower(fl.page_navigation) like '%entrance/index.htm%' or  lower(fl.page_navigation) like '%/acquisiton/entrance%') and (lower(fl.page_navigation) like '%home%' or lower(fl.page_navigation) like '%new_category%') as with_entrance_and_home

     , cast(f.unique_storiesclick as double) as unique_storiesclick

     , cast(f.count_click_filter_group as double) as count_click_filter_group
     , cast(f.count_click_filter_size as double) as count_click_filter_size
     , cast(f.count_click_filter_designer as double) as count_click_filter_designer
     , cast(f.count_apply_filter_size as double) as count_apply_filter_size
     , cast(f.count_apply_filter_designer as double) as count_apply_filter_designer

     , cast(f.count_diamond_article_seeall_clicks as double) as count_diamond_article_seeall_clicks
     , cast(f.count_diamond_article_slider_productclicks as double) as count_diamond_article_slider_productclicks

     ---loyalty metrics
     , cast(f.count_loyalty_program_views as double) as count_loyalty_program_views
     , cast(f.count_points_history_views as double) as count_points_history_views
     , cast(f.count_clicks_on_collect_option as double) as count_clicks_on_collect_option

from base f
left join {{ ref('dim_session_page_screen') }} fl on f.session_id_adj = fl.session_id_adj   and f.event_date = fl.event_date
left join {{ ref('dt_session_impressions') }} imp on f.event_date = imp.event_date  and f.session_id = imp.session_id
