{{
    config(
      unique_key='reporting_week',
      properties={"partitioning": "ARRAY['reporting_week']"},
	    on_schema_change='append_new_columns',
      tags=["level7", "starburst"],
    )
}}


{% set run_date = modules.datetime.date.today() %}  -- Keep as a date object
{% set current_monday = modules.datetime.date.today() - modules.datetime.timedelta(days=modules.datetime.date.today().weekday()) %}  -- Determine the Monday of the current week

-- Set start_date to two weeks ago from Monday of this week
{% set start_date = current_monday - modules.datetime.timedelta(weeks=10) %}

-- Set end_date to be the start of the current week, i.e., this Monday
{% set end_date = current_monday %}

select 
reporting_week
, customer_country_code
, application_environment
, customer_marketing_channel
--,date_trunc('month', cohort_timestamp_utc) as first_purchase_cohort_month

,case 
    when user_days_since_registration is null then 'n/a'
    when user_days_since_registration <= 7   then '0-7'
    when user_days_since_registration <= 30  then '8-30'
    when user_days_since_registration <= 180 then '31-180'
    when user_days_since_registration > 180  then '>180'
    end 
as user_days_since_registration_group
,case 
    when user_days_since_first_purchase is null then 'n/a'
    when user_days_since_first_purchase <= 7   then '0-7'
    when user_days_since_first_purchase <= 30  then '8-30'
    when user_days_since_first_purchase <= 180 then '31-180'
    when user_days_since_first_purchase > 180  then '>180'
    end 
as user_days_since_first_purchase_group

,case 
    when user_days_since_activation is null then 'n/a'
    when user_days_since_activation <= 7   then '0-7'
    when user_days_since_activation <= 30  then '8-30'
    when user_days_since_activation <= 180 then '31-180'
    when user_days_since_activation > 180  then '>180'
    end 
as user_days_since_first_activation_group
, customer_segment
, user_club

, with_app
, with_web

-- Flags, so that we can define onsite segments (in power bi ) 
, coalesce(count_productclicks, 0) >0 as with_productclick
, coalesce(unique_itemid_view_per_session, 0) >0 as with_productview
, coalesce(unique_itemid_view_per_session, 0) >=3 as with_3_or_more_productview

, coalesce(count_addtocarts, 0) >0 as with_a2c
, coalesce(count_addtowishlists, 0) >0 as with_a2w
, coalesce(sessions_w_view_cart, 0) >0 as with_view_cart
, coalesce(count_transactions, 0) >0 as with_transaction
, coalesce(sessions_w_view_shipping, 0) >0 as with_checkout_shipping
, coalesce(sessions_w_view_summary, 0) >0 as with_checkout_summary

, coalesce(count_pagescreen_views, 0) <=1 as is_bouncer

, SUM(visit_days_per_week)                             AS visit_days_per_week
, SUM(unique_stories_click_per_session)                AS unique_stories_click_per_session
, SUM(sessions_w_addtocart)                            AS sessions_w_addtocart
, SUM(count_addtocarts)                                AS count_addtocarts
, SUM(sessions_w_view_cart)                            AS sessions_w_view_cart
, SUM(sessions_w_home_pageview)                        AS sessions_w_home_pageview
, SUM(unique_itemid_view_per_session)                  AS unique_style_detail_view_per_session
, SUM(sessions_w_recommendation_views)                 AS sessions_w_recommendation_views
, SUM(sessions_w_invitations_sent)                     AS sessions_w_invitations_sent
, SUM(count_storieslist_pageviews)                     AS count_storieslist_pageviews
, SUM(count_categorylist_pageviews)                    AS count_categorylist_pageviews
, SUM(count_searchlist_pageviews)                      AS count_searchlist_pageviews
, SUM(count_designerlist_pageviews)                    AS count_designerlist_pageviews
, SUM(count_wishlist_pageviews)                        AS count_wishlist_pageviews
, SUM(count_diamondlist_pageviews)                     AS count_diamondlist_pageviews
, SUM(sessions_w_storieslist_to_pdp)                   AS sessions_w_storieslist_to_pdp
, SUM(sessions_w_categorylist_to_pdp)                  AS sessions_w_categorylist_to_pdp
, SUM(sessions_w_searchlist_to_pdp)                    AS sessions_w_searchlist_to_pdp
, SUM(sessions_w_designerlist_to_pdp)                  AS sessions_w_designerlist_to_pdp
, SUM(sessions_w_diamondlist_to_pdp)                   AS sessions_w_diamondlist_to_pdp
, SUM(sessions_w_addtowishlist)                        AS sessions_w_addtowishlist
, SUM(count_addtowishlists)                            AS count_addtowishlists
, SUM(sessions_w_view_shipping)                        AS sessions_w_view_shipping
, SUM(sessions_w_view_summary)                         AS sessions_w_view_summary
, SUM(sessions_w_click_purchase)                       AS sessions_w_click_purchase
, SUM(sessions_w_purchase)                             AS sessions_w_purchase
, SUM(count_transactions)                              AS count_transactions
, SUM(count_pagescreen_views)                          AS count_pagescreen_views
, SUM(count_productclicks)                             AS count_productclicks
, SUM(count_productclicks_stories)                     AS count_productclicks_stories
, SUM(count_productclicks_designer)                    AS count_productclicks_designer
, SUM(count_productclicks_search)                      AS count_productclicks_search
, SUM(count_productclicks_category)                    AS count_productclicks_category
, SUM(count_productclicks_diamond)                     AS count_productclicks_diamond
, SUM(sessions_w_add_favourite_designer)               AS sessions_w_add_favourite_designer
, SUM(sessions_w_remove_favourite_designer)            AS sessions_w_remove_favourite_designer
, SUM(unique_product_impressions_per_session)          AS unique_style_impressions_per_session
, SUM(unique_product_impressions_stories_per_session)  AS unique_style_impressions_stories_per_session
, SUM(unique_product_impressions_designers_per_session)AS unique_style_impressions_designers_per_session
, SUM(unique_product_impressions_search_per_session)   AS unique_style_impressions_search_per_session
, SUM(unique_product_impressions_category_per_session) AS unique_style_impressions_category_per_session
, SUM(unique_product_impressions_diamond_per_session)  AS unique_style_impressions_diamond_per_session
, SUM(count_sessions)                                  AS count_sessions

 -- USER COUNTS
, COUNT(DISTINCT USER_ID)                                                              AS users
, COUNT(DISTINCT CASE WHEN unique_itemid_view_per_session > 0 THEN user_id END)        AS users_w_productview
, COUNT(DISTINCT CASE WHEN unique_stories_click_per_session > 0 THEN user_id END)      AS users_w_storiesclick
, COUNT(DISTINCT CASE WHEN count_addtocarts > 0 THEN user_id END)                      AS users_w_a2c
, COUNT(DISTINCT CASE WHEN count_addtowishlists > 0 THEN user_id END)                  AS users_w_a2w
, COUNT(DISTINCT CASE WHEN count_addtocarts > 0 OR count_addtowishlists > 0 
                      THEN user_id END)                                               AS users_w_a2c_or_a2w
, COUNT(DISTINCT CASE WHEN count_transactions > 0 THEN user_id END)                    AS users_w_transaction

, COUNT(DISTINCT CASE WHEN sessions_w_recommendation_views > 0 THEN user_id END)       AS users_w_recommendation_view
, COUNT(DISTINCT CASE WHEN COALESCE(unique_itemid_view_per_session, 0) >= 3 
                      THEN user_id END)                                               AS users_w_3_or_more_productviews

, COUNT(DISTINCT CASE WHEN sessions_w_view_shipping > 0 THEN user_id END)              AS users_w_view_shipping
, COUNT(DISTINCT CASE WHEN sessions_w_view_summary > 0 THEN user_id END)               AS users_w_view_summary
, COUNT(DISTINCT CASE WHEN sessions_w_click_purchase > 0 THEN user_id END)             AS users_w_click_purchase
, COUNT(DISTINCT CASE WHEN sessions_w_purchase > 0 THEN user_id END)                   AS users_w_purchase

, COUNT(DISTINCT CASE WHEN sessions_w_recommendation_views > 0 THEN user_id END)       AS users_w_recommendation_visit
, COUNT(DISTINCT CASE WHEN sessions_w_invitations_sent > 0 THEN user_id END)           AS users_w_invitation_sent

, COUNT(DISTINCT CASE WHEN count_storieslist_pageviews > 0 THEN user_id END)       AS users_w_PL_stories
, COUNT(DISTINCT CASE WHEN count_categorylist_pageviews > 0 THEN user_id END)      AS users_w_PL_category
, COUNT(DISTINCT CASE WHEN count_searchlist_pageviews > 0 THEN user_id END)        AS users_w_PL_search
, COUNT(DISTINCT CASE WHEN count_designerlist_pageviews > 0 THEN user_id END)      AS users_w_PL_designer
, COUNT(DISTINCT CASE WHEN count_storieslist_pageviews > 0 
                        OR count_categorylist_pageviews > 0 
                        OR count_searchlist_pageviews > 0 
                        OR count_designerlist_pageviews > 0 
                      THEN user_id END)                                               AS users_w_PL

, COUNT(DISTINCT CASE WHEN sessions_w_add_favourite_designer > 0 THEN user_id END)     AS users_w_add_favourite_designer
, COUNT(DISTINCT CASE WHEN sessions_w_remove_favourite_designer > 0 THEN user_id END)  AS users_w_remove_favourite_designer

--diamond article users metrics
, COUNT(DISTINCT CASE WHEN count_diamondlist_pageviews > 0 then user_id end) AS users_w_PL_diamond
, COUNT(DISTINCT CASE WHEN count_diamond_article_seeall_clicks>0 
                            OR count_diamond_article_slider_productclicks>0 
                            OR count_diamondlist_pageviews>0 
                      THEN user_id END ) AS users_w_diamond_article_interaction

from  {{ ref('dt_user_fct_weekly') }}
where reporting_week between date( '{{ start_date }}' ) and date( '{{ end_date }}' )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21