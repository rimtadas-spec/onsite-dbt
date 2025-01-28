{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level0"],
    )
}}



{% if is_incremental() %}
-- the incremental load

select 'GA4' as ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , application_environment
     , app_country
     , country
     , user_reg_channel
     , userRegistrationSource_acquisition
     , userclub
     , cast(userDaysSinceRegistration as varchar) as userDaysSinceRegistration
     , app_version
     , platform
     , device_category
     , language
     , browser
     , browser_version
     , traffic_source
     , traffic_medium
     , regexp_replace(traffic_campaign,'%(25)*3a', ':') as traffic_campaign
     , traffic_source_attributed
     , regexp_replace(traffic_campaign_attributed,'%(25)*3a', ':') as traffic_campaign_attributed
     , traffic_medium_attributed
     , cast(checkout_express as boolean) as checkout_express
     , cast(checkout_coupon as boolean) as checkout_coupon
     , cast(sessions as double) as sessions
     , cast(sessions_loggedin as double) as sessions_loggedin
     , cast(users as double) as users
     , cast(session_start_events as double) as session_start_events
     , cast(sessions_w_sessionstart as double) as sessions_w_sessionstart
     , cast(sessions_w_a2c as double) as sessions_w_a2c
     , cast(sessions_w_productclick as double) as sessions_w_productclick
     , cast(sessions_w_view_cart as double) as sessions_w_view_cart
     , cast(sessions_w_view_shipping as double) as sessions_w_view_shipping
     , cast(sessions_w_view_billing as double) as sessions_w_view_billing
     , cast(sessions_w_view_payment as double) as sessions_w_view_payment
     , cast(sessions_w_view_summary as double) as sessions_w_view_summary
     , cast(sessions_w_click_purchase as double) as sessions_w_click_purchase
     , cast(sessions_w_purchase as double) as sessions_w_purchase
     , cast(transactionvalue as double) as transactionvalue
     , cast(productclick_events as double) as productclick_events
     , cast(addtocart_events as double) as addtocart_events
     , cast(addtowishlist_events as double) as addtowishlist_events
     , cast(campaignclick_events as double) as campaignclick_events
     , cast(sessions_home as double) as sessions_home
     , cast(sessions_PL_Campaign as double) as sessions_PL_Campaign
     , cast(sessions_PL_Category as double) as sessions_PL_Category
     , cast(sessions_PL_Search as double) as sessions_PL_Search
     , cast(sessions_PL_Design as double) as sessions_PL_Design
     , cast(sessions_PL_Wishlist as double) as sessions_PL_Wishlist
     , cast(sessions_cart as double) as sessions_cart
     , cast(views_PL_Campaign as double) as views_PL_Campaign
     , cast(views_PL_Category as double) as views_PL_Category
     , cast(views_PL_Search as double) as views_PL_Search
     , cast(views_PL_Design as double) as views_PL_Design
     , cast(views_PL_Wishlist as double) as views_PL_Wishlist
     , cast(sessions_PL_Campaign_to_PDP as double) as sessions_PL_Campaign_to_PDP
     , cast(sessions_PL_Search_to_PDP as double) as sessions_PL_Search_to_PDP
     , cast(sessions_PL_Category_to_PDP as double) as sessions_PL_Category_to_PDP
     , cast(sessions_PL_Design_to_PDP as double) as sessions_PL_Design_to_PDP
     , cast(sessions_w_purchase_coupon as double) as sessions_w_purchase_coupon
     , cast(sessions_w_invitation_page as double) as sessions_w_invitation_page
     , cast(sessions_w_invitation_sent as double) as sessions_w_invitation_sent
     , cast(sessions_PL_Overall as double) as sessions_PL_Overall
     , cast(sessions_PL_Overall_to_PDP as double) as sessions_PL_Overall_to_PDP
     , cast(sessions_w_a2w_pl as double) as sessions_w_a2w_pl
     , cast(addtowishlist_events_pl as double) as addtowishlist_events_pl
     , cast(sessions_exit_home as double) as sessions_exit_home
     , cast(sessions_exit_PL_Campaign as double) as sessions_exit_PL_Campaign
     , cast(sessions_exit_PL_Category as double) as sessions_exit_PL_Category
     , cast(sessions_exit_PL_Search as double) as sessions_exit_PL_Search
     , cast(sessions_exit_PL_Design as double) as sessions_exit_PL_Design
     , cast(sessions_exit_Wishlist as double) as sessions_exit_Wishlist
     , cast(sessions_exit_PDP as double) as sessions_exit_PDP
     , cast(sessions_exit_Cart as double) as sessions_exit_Cart
     , cast(sessions_w_a2c_cart as double) as sessions_w_a2c_cart
     , cast(sessions_w_a2w_cart as double) as sessions_w_a2w_cart
     , cast(sessions_w_removefromcart as double) as sessions_w_removefromcart
     , cast(sessions_w_emptycartview as double) as sessions_w_emptycartview
     , cast(sessions_w_productview as double) as sessions_w_productview
     , cast(productview_events as double) as productview_events
     , cast(sessions_w_campaignclick as double) as sessions_w_campaignclick
     , cast(sessions_w_homeonly as double) as sessions_w_homeonly
     , cast(sessions_w_hometocampaign as double) as sessions_w_hometocampaign
     , cast(sessions_w_hometocategory as double) as sessions_w_hometocategory
     , cast(sessions_w_hometosearch as double) as sessions_w_hometosearch
     , cast(sessions_w_hometodesigner as double) as sessions_w_hometodesigner
     , cast(sessions_w_homefeedclick as double) as sessions_w_homefeedclick
     , cast(sessions_w_entrance as double) as sessions_w_entrance
     , cast(sessions_w_entrance_and_home as double) as sessions_w_entrance_and_home
     , cast(sessions_w_a2w as double) as sessions_w_a2w
     , cast(sessions_w_redeem_voucher_error as double) as sessions_w_redeem_voucher_error
     , cast(sessions_w_view_cart_and_redeem_voucher_error as double) as sessions_w_view_cart_and_redeem_voucher_error
     , cast(sessions_w_hometopdp as double) as sessions_w_hometopdp
     , cast(addtowishlist_events_cart as double) as addtowishlist_events_cart
     , cast(sessions_w_addtowishlist_pdp as double) as sessions_w_addtowishlist_pdp
     , cast(addtowishlist_events_pdp as double) as addtowishlist_events_pdp
     , cast(sessions_w_apply_filter as double) as sessions_w_apply_filter
     , cast(apply_filter_events as double) as apply_filter_events
     , cast(products_w_apply_filter_session as double) as products_w_apply_filter_session
     , cast(products_wo_apply_filter_session as double) as products_wo_apply_filter_session
     , cast(sessions_w_apply_filter_productclick as double) as sessions_w_apply_filter_productclick
     , cast(sessions_w_apply_filter_a2c as double) as sessions_w_apply_filter_a2c
     , cast(sessions_w_apply_filter_a2w as double) as sessions_w_apply_filter_a2w
     , cast(sessions_w_apply_filter_purchase as double) as sessions_w_apply_filter_purchase
     , cast(sessions_wo_apply_filter_productclick as double) as sessions_wo_apply_filter_productclick
     , cast(sessions_wo_apply_filter_a2c as double) as sessions_wo_apply_filter_a2c
     , cast(sessions_wo_apply_filter_a2w as double) as sessions_wo_apply_filter_a2w
     , cast(sessions_wo_apply_filter_purchase as double) as sessions_wo_apply_filter_purchase
     , cast(sessions_w_a2c_wishlist as double) as sessions_w_a2c_wishlist
from {{ source('ga4_reporting', 'sessions_metrics') }}
where event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}



{% else %}
-- the full load

with ga4 as (
select 'GA4' as ga_source
      , event_date
      , application_environment
      , app_country
      , country
      , user_reg_channel
      , userRegistrationSource_acquisition
      , userclub
      , userDaysSinceRegistration
      , app_version
      , platform
      , device_category
      , language
      , browser
      , browser_version
      , traffic_source
      , traffic_medium
      --, traffic_campaign
      , regexp_replace(traffic_campaign,'%(25)*3a', ':') as traffic_campaign
      , traffic_source_attributed
      --, traffic_campaign_attributed
      , regexp_replace(traffic_campaign_attributed,'%(25)*3a', ':') as traffic_campaign_attributed
      , traffic_medium_attributed
      , checkout_express
      , checkout_coupon
      , sessions
      , sessions_loggedin
      , users
      , session_start_events
      , sessions_w_sessionstart
      , sessions_w_a2c
      , sessions_w_productclick
      , sessions_w_view_cart
      , sessions_w_view_shipping
      , sessions_w_view_billing
      , sessions_w_view_payment
      , sessions_w_view_summary
      , sessions_w_click_purchase
      , sessions_w_purchase
      , transactionvalue
      , productclick_events
      , addtocart_events
      , addtowishlist_events
      , campaignclick_events
      , sessions_home
      , sessions_PL_Campaign
      , sessions_PL_Category
      , sessions_PL_Search
      , sessions_PL_Design
      , sessions_PL_Wishlist
      , sessions_cart
      , views_PL_Campaign
      , views_PL_Category
      , views_PL_Search
      , views_PL_Design
      , views_PL_Wishlist
      , sessions_PL_Campaign_to_PDP
      , sessions_PL_Search_to_PDP
      , sessions_PL_Category_to_PDP
      , sessions_PL_Design_to_PDP
      , sessions_w_purchase_coupon
      , sessions_w_invitation_page
      , sessions_w_invitation_sent
      , sessions_PL_Overall
      , sessions_PL_Overall_to_PDP
      , sessions_w_a2w_pl
      , addtowishlist_events_pl
      , sessions_exit_home
      , sessions_exit_PL_Campaign
      , sessions_exit_PL_Category
      , sessions_exit_PL_Search
      , sessions_exit_PL_Design
      , sessions_exit_Wishlist
      , sessions_exit_PDP
      , sessions_exit_Cart
      , sessions_w_a2c_cart
      , sessions_w_a2w_cart
      , sessions_w_removefromcart
      , sessions_w_emptycartview
      , sessions_w_productview
      , productview_events
      , sessions_w_campaignclick
      , sessions_w_homeonly
      , sessions_w_hometocampaign
      , sessions_w_hometocategory
      , sessions_w_hometosearch
      , sessions_w_hometodesigner
      , sessions_w_homefeedclick
      , sessions_w_entrance
      , sessions_w_entrance_and_home
      , sessions_w_a2w
      , sessions_w_redeem_voucher_error
      , sessions_w_view_cart_and_redeem_voucher_error
      , sessions_w_hometopdp
      , addtowishlist_events_cart
      , sessions_w_addtowishlist_pdp
      , addtowishlist_events_pdp
      , sessions_w_apply_filter
      , apply_filter_events
      , products_w_apply_filter_session
      , products_wo_apply_filter_session
      , sessions_w_apply_filter_productclick
      , sessions_w_apply_filter_a2c
      , sessions_w_apply_filter_a2w
      , sessions_w_apply_filter_purchase
      , sessions_wo_apply_filter_productclick
      , sessions_wo_apply_filter_a2c
      , sessions_wo_apply_filter_a2w
      , sessions_wo_apply_filter_purchase
      , sessions_w_a2c_wishlist
from {{ source('ga4_reporting', 'sessions_metrics') }}
where event_date >= date('2023-09-01')
)

, ua as (
select 'UA' as ga_source
      , visit_date as event_date
      , applicationEnvironment as application_environment
      , app_country
      , '' as country
      , user_reg_source as user_reg_channel
      , '' as userRegistrationSource_acquisition
      , club as userclub
      , '' as userDaysSinceRegistration
      , '' as app_version
      , '' as platform
      , device_type as device_category
      , '' as language
      , '' as browser
      , '' as browser_version
      , '' as traffic_source
      , '' as traffic_medium
      , '' as traffic_campaign
      , '' as traffic_source_attributed
      , '' as traffic_campaign_attributed
      , '' as traffic_medium_attributed
      , null as checkout_express
      , null as checkout_coupon
      , null as sessions
      , sessions_loggedin
      , null as users
      , null as session_start_events
      , null as sessions_w_sessionstart
      , sessions_w_a2c
      , null as sessions_w_productclick
      , sessions_w_checkout_cart as sessions_w_view_cart
      , sessions_w_checkout_shipping as sessions_w_view_shipping
      , sessions_w_checkout_billing as sessions_w_view_billing
      , sessions_w_checkout_payment as sessions_w_view_payment
      , sessions_w_checkout_summary as sessions_w_view_summary
      , sessions_w_checkout_purchasebutton as sessions_w_click_purchase
      , sessions_w_orderconfirmation as sessions_w_purchase
      , null as transactionvalue
      , null as productclick_events, null as addtocart_events, null as addtowishlist_events, null as campaignclick_events, null as sessions_home
      , sessions_PL_Campaign, sessions_PL_Category, sessions_PL_Search, sessions_PL_Design, sessions_PL_Wishlist
      , null as sessions_cart
      , views_PL_Campaign, views_PL_Category, views_PL_Search, views_PL_Design, null as views_PL_wishlist
      , sessions_PL_Campaign_to_PDP, sessions_PL_Search_to_PDP, sessions_PL_Category_to_PDP, sessions_PL_Design_to_PDP
      , null as sessions_w_purchase_coupon
      , sessions_w_invitation_page, sessions_w_invitation_sent
      , sessions_PL_Overall, sessions_PL_Overall_to_PDP
      , sessions_w_a2w_pl, addtowishlist_events_pl
      , null as sessions_exit_home
      , sessions_exit_PL_Campaign, sessions_exit_PL_Category, sessions_exit_PL_Search, sessions_exit_PL_Design, sessions_exit_Wishlist
      , null as sessions_exit_PDP
      , null as sessions_exit_Cart
      , null as sessions_w_a2c_cart
      , null as sessions_w_a2w_cart
      , null as sessions_w_removefromcart
      , null as sessions_w_emptycartview
      , null as sessions_w_productview
      , null as productview_event
      , null as sessions_w_campaignclick
      , null as sessions_w_homeonly
      , null as sessions_w_hometocampaign
      , null as sessions_w_hometocategory
      , null as sessions_w_hometosearch
      , null as sessions_w_hometodesigner
      , null as sessions_w_homefeedclick
      , null as sessions_w_entrance
      , null as sessions_w_entrance_and_home
      , sessions_w_a2w
      , null as sessions_w_redeem_voucher_error
      , null as sessions_w_view_cart_and_redeem_voucher_error
      , null as sessions_w_hometopdp
      , null as addtowishlist_events_cart
      , null as sessions_w_addtowishlist_pdp
      , null as addtowishlist_events_pdp
      , null as sessions_w_apply_filter
      , null as apply_filter_events
      , null as products_w_apply_filter_session
      , null as products_wo_apply_filter_session
      , null as sessions_w_apply_filter_productclick
      , null as sessions_w_apply_filter_a2c
      , null as sessions_w_apply_filter_a2w
      , null as sessions_w_apply_filter_purchase
      , null as sessions_wo_apply_filter_productclick
      , null as sessions_wo_apply_filter_a2c
      , null as sessions_wo_apply_filter_a2w
      , null as sessions_wo_apply_filter_purchase
      , sessions_w_addtocart_wishlist as sessions_w_a2c_wishlist
from {{ source('universal_analytics', 'ua_sessions_aggregated') }}
where visit_date <= date('2023-08-31')
)

select ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , application_environment
     , app_country
     , country
     , user_reg_channel
     , userRegistrationSource_acquisition
     , userclub
     , cast(userDaysSinceRegistration as varchar) as userDaysSinceRegistration
     , app_version
     , platform
     , device_category
     , language
     , browser
     , browser_version
     , traffic_source
     , traffic_medium
     , traffic_campaign
     , traffic_source_attributed
     , traffic_campaign_attributed
     , traffic_medium_attributed
     , cast(checkout_express as boolean) as checkout_express
     , cast(checkout_coupon as boolean) as checkout_coupon
     , cast(sessions as double) as sessions
     , cast(sessions_loggedin as double) as sessions_loggedin
     , cast(users as double) as users
     , cast(session_start_events as double) as session_start_events
     , cast(sessions_w_sessionstart as double) as sessions_w_sessionstart
     , cast(sessions_w_a2c as double) as sessions_w_a2c
     , cast(sessions_w_productclick as double) as sessions_w_productclick
     , cast(sessions_w_view_cart as double) as sessions_w_view_cart
     , cast(sessions_w_view_shipping as double) as sessions_w_view_shipping
     , cast(sessions_w_view_billing as double) as sessions_w_view_billing
     , cast(sessions_w_view_payment as double) as sessions_w_view_payment
     , cast(sessions_w_view_summary as double) as sessions_w_view_summary
     , cast(sessions_w_click_purchase as double) as sessions_w_click_purchase
     , cast(sessions_w_purchase as double) as sessions_w_purchase
     , cast(transactionvalue as double) as transactionvalue
     , cast(productclick_events as double) as productclick_events
     , cast(addtocart_events as double) as addtocart_events
     , cast(addtowishlist_events as double) as addtowishlist_events
     , cast(campaignclick_events as double) as campaignclick_events
     , cast(sessions_home as double) as sessions_home
     , cast(sessions_PL_Campaign as double) as sessions_PL_Campaign
     , cast(sessions_PL_Category as double) as sessions_PL_Category
     , cast(sessions_PL_Search as double) as sessions_PL_Search
     , cast(sessions_PL_Design as double) as sessions_PL_Design
     , cast(sessions_PL_Wishlist as double) as sessions_PL_Wishlist
     , cast(sessions_cart as double) as sessions_cart
     , cast(views_PL_Campaign as double) as views_PL_Campaign
     , cast(views_PL_Category as double) as views_PL_Category
     , cast(views_PL_Search as double) as views_PL_Search
     , cast(views_PL_Design as double) as views_PL_Design
     , cast(views_PL_Wishlist as double) as views_PL_Wishlist
     , cast(sessions_PL_Campaign_to_PDP as double) as sessions_PL_Campaign_to_PDP
     , cast(sessions_PL_Search_to_PDP as double) as sessions_PL_Search_to_PDP
     , cast(sessions_PL_Category_to_PDP as double) as sessions_PL_Category_to_PDP
     , cast(sessions_PL_Design_to_PDP as double) as sessions_PL_Design_to_PDP
     , cast(sessions_w_purchase_coupon as double) as sessions_w_purchase_coupon
     , cast(sessions_w_invitation_page as double) as sessions_w_invitation_page
     , cast(sessions_w_invitation_sent as double) as sessions_w_invitation_sent
     , cast(sessions_PL_Overall as double) as sessions_PL_Overall
     , cast(sessions_PL_Overall_to_PDP as double) as sessions_PL_Overall_to_PDP
     , cast(sessions_w_a2w_pl as double) as sessions_w_a2w_pl
     , cast(addtowishlist_events_pl as double) as addtowishlist_events_pl
     , cast(sessions_exit_home as double) as sessions_exit_home
     , cast(sessions_exit_PL_Campaign as double) as sessions_exit_PL_Campaign
     , cast(sessions_exit_PL_Category as double) as sessions_exit_PL_Category
     , cast(sessions_exit_PL_Search as double) as sessions_exit_PL_Search
     , cast(sessions_exit_PL_Design as double) as sessions_exit_PL_Design
     , cast(sessions_exit_Wishlist as double) as sessions_exit_Wishlist
     , cast(sessions_exit_PDP as double) as sessions_exit_PDP
     , cast(sessions_exit_Cart as double) as sessions_exit_Cart
     , cast(sessions_w_a2c_cart as double) as sessions_w_a2c_cart
     , cast(sessions_w_a2w_cart as double) as sessions_w_a2w_cart
     , cast(sessions_w_removefromcart as double) as sessions_w_removefromcart
     , cast(sessions_w_emptycartview as double) as sessions_w_emptycartview
     , cast(sessions_w_productview as double) as sessions_w_productview
     , cast(productview_events as double) as productview_events
     , cast(sessions_w_campaignclick as double) as sessions_w_campaignclick
     , cast(sessions_w_homeonly as double) as sessions_w_homeonly
     , cast(sessions_w_hometocampaign as double) as sessions_w_hometocampaign
     , cast(sessions_w_hometocategory as double) as sessions_w_hometocategory
     , cast(sessions_w_hometosearch as double) as sessions_w_hometosearch
     , cast(sessions_w_hometodesigner as double) as sessions_w_hometodesigner
     , cast(sessions_w_homefeedclick as double) as sessions_w_homefeedclick
     , cast(sessions_w_entrance as double) as sessions_w_entrance
     , cast(sessions_w_entrance_and_home as double) as sessions_w_entrance_and_home
     , cast(sessions_w_a2w as double) as sessions_w_a2w
     , cast(sessions_w_redeem_voucher_error as double) as sessions_w_redeem_voucher_error
     , cast(sessions_w_view_cart_and_redeem_voucher_error as double) as sessions_w_view_cart_and_redeem_voucher_error
     , cast(sessions_w_hometopdp as double) as sessions_w_hometopdp
     , cast(addtowishlist_events_cart as double) as addtowishlist_events_cart
     , cast(sessions_w_addtowishlist_pdp as double) as sessions_w_addtowishlist_pdp
     , cast(addtowishlist_events_pdp as double) as addtowishlist_events_pdp
     , cast(sessions_w_apply_filter as double) as sessions_w_apply_filter
     , cast(apply_filter_events as double) as apply_filter_events
     , cast(products_w_apply_filter_session as double) as products_w_apply_filter_session
     , cast(products_wo_apply_filter_session as double) as products_wo_apply_filter_session
     , cast(sessions_w_apply_filter_productclick as double) as sessions_w_apply_filter_productclick
     , cast(sessions_w_apply_filter_a2c as double) as sessions_w_apply_filter_a2c
     , cast(sessions_w_apply_filter_a2w as double) as sessions_w_apply_filter_a2w
     , cast(sessions_w_apply_filter_purchase as double) as sessions_w_apply_filter_purchase
     , cast(sessions_wo_apply_filter_productclick as double) as sessions_wo_apply_filter_productclick
     , cast(sessions_wo_apply_filter_a2c as double) as sessions_wo_apply_filter_a2c
     , cast(sessions_wo_apply_filter_a2w as double) as sessions_wo_apply_filter_a2w
     , cast(sessions_wo_apply_filter_purchase as double) as sessions_wo_apply_filter_purchase
     , cast(sessions_w_a2c_wishlist as double) as sessions_w_a2c_wishlist
from (
select * from ga4
union all
select * from ua
)

{% endif %}