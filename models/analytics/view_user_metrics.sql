{{
    config(
      materialized='incremental',
      unique_key='report_date',
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","view","level0"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}



select 'GA4' as ga_source
     , report_date
     , time_span
     , applicationEnvironment
     , coalesce(userClub,'Total') as userClub
     , cast(with_app as boolean) as with_app
     , cast(with_web as boolean) as with_web
     , applicationCountry
     , days_since_registration
     , userRegistrationChannel
     , userRegistrationSource_acquisition
     , cast(with_productclick as boolean) as with_productclick
     , cast(with_productview as boolean) as with_productview
     , cast(with_3_or_more_productviews as boolean) as with_3_or_more_productviews
     , cast(with_campaignclick as boolean) as with_campaignclick
     , cast(with_plp_visit as boolean) as with_plp_visit
     , cast(with_a2c as boolean) as with_a2c
     , cast(with_a2w as boolean) as with_a2w
     , cast(with_view_cart as boolean) as with_view_cart
     , cast(with_transaction as boolean) as with_transaction
     , cast(with_checkout_shipping as boolean) as with_checkout_shipping
     , cast(with_checkout_summary as boolean) as with_checkout_summary
     , cast(is_bouncer as boolean) as is_bouncer
     , cast(days_to_next_transaction as bigint) as days_to_next_transaction
     , cast(productclick as double) as productclick
     , cast(campaignclick as double) as campaignclick
     , cast(addtocart as double) as addtocart
     , cast(cnt_productclick as double) as cnt_productclick
     , cast(users as double) as users
     , cast(productviews as double) as productviews
     , cast(users_w_productview as double) as users_w_productview
     , cast(users_w_campaignclick as double) as users_w_campaignclick
     , cast(users_w_a2c as double) as users_w_a2c
     , cast(users_w_transaction as double) as users_w_transaction
     , cast(users_w_recommendationpage as double) as users_w_recommendationpage
     , cast(users_w_invitationsent as double) as users_w_invitationsent
     , cast(users_w_PL_campaign as double) as users_w_PL_campaign
     , cast(users_w_PL_category as double) as users_w_PL_category
     , cast(users_w_PL_search as double) as users_w_PL_search
     , cast(users_w_PL_designer as double) as users_w_PL_designer
     , cast(users_w_PL_campaign_to_PDP as double) as users_w_PL_campaign_to_PDP
     , cast(users_w_PL_category_to_PDP as double) as users_w_PL_category_to_PDP
     , cast(users_w_PL_search_to_PDP as double) as users_w_PL_search_to_PDP
     , cast(users_w_PL_design_to_PDP as double) as users_w_PL_design_to_PDP
     , cast(PL_campaign_views as double) as PL_campaign_views
     , cast(PL_category_views as double) as PL_category_views
     , cast(PL_search_views as double) as PL_search_views
     , cast(PL_designer_views as double) as PL_designer_views
     , cast(users_w_home as double) as users_w_home
     , cast(users_w_home_to_PL_Campaign as double) as users_w_home_to_PL_Campaign
     , cast(users_w_home_to_PL_category as double) as users_w_home_to_PL_category
     , cast(users_w_home_to_PL_search as double) as users_w_home_to_PL_search
     , cast(users_w_home_to_PL_designer as double) as users_w_home_to_PL_designer
     , cast(users_w_3_or_more_productviews as double) as users_w_3_or_more_productviews
     , cast(addtowishlist as double) as addtowishlist
     , cast(users_w_a2w as double) as users_w_a2w
     , cast(users_w_a2w_or_a2c as double) as users_w_a2w_or_a2c
     , cast(users_w_PL as double) as users_w_PL
     , cast(users_w_PL_to_pdp as double) as users_w_PL_to_pdp
     , cast(users_w_view_shipping as double) as users_w_view_shipping
     , cast(users_w_view_summary as double) as users_w_view_summary
     , cast(users_w_click_purchase as double) as users_w_click_purchase
     , cast(pagescreen_views as double) as pagescreen_views
     , cast(pdp_impressions as double) as pdp_impressions
     , cast(pdp_impressions_campaign as double) as pdp_impressions_campaign
     , cast(pdp_impressions_category as double) as pdp_impressions_category
     , cast(pdp_impressions_search as double) as pdp_impressions_search
     , cast(pdp_impressions_design as double) as pdp_impressions_design
     , cast(sessions as double) as sessions
     , cast(users_homebouncer as double) as users_homebouncer
     , cast(users_w_homefeedclick as double) as users_w_homefeedclick
     , cast(productclicks_campaign as double) as productclicks_campaign
     , cast(productclicks_designers as double) as productclicks_designers
     , cast(productclick_search as double) as productclick_search
     , cast(productclick_category as double) as productclick_category
     , cast(users_w_added_favourite_designer as double) as users_w_added_favourite_designer
     , cast(users_w_removed_favourite_designer as double) as users_w_removed_favourite_designer
     , cast(users_w_homefeedclick_retained_7d as double) as users_w_homefeedclick_retained_7d
     , cast(users_w_campaignclick_retained_7d as double) as users_w_campaignclick_retained_7d
from  {{ source('ga4_reporting', 'user_metrics') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    report_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    report_date between date('2023-11-01') and {{var("end_dt_1")}}
{% endif %}
--
and applicationenvironment not in ('APP_nodevice')
and applicationenvironment is not null