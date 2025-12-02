{{
    config(
      unique_key='reporting_month',
      properties={"partitioning": "ARRAY['reporting_month']"},
	    on_schema_change='append_new_columns',
      tags=["level6", "starburst"],
    )
}}




-- set date variables
    -- start date is calculated as the beginning of the week as of run_date - 43 and then as the beginning of the respective week.
{% set start_date = "date_trunc('week', date(" ~ var("start_dt_43") ~ "))" %}
--{% set start_date = "'2024-01-01'" %}
{% set end_date = var("end_dt_1") %}


with 
base as ( 
    select date_trunc('month', event_date) as reporting_month, 
    a.* 
    from {{ ref('fct_user') }} a 
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)
,base2 as 
(select a.*
,last_value(customer_segment) over (partition by user_id, reporting_month order by event_date asc) as last_customer_segment
,last_value(user_club) over (partition by user_id, reporting_month order by event_date asc) as last_user_club
,last_value(is_newsletter_daily) over (partition by user_id, reporting_month order by event_date asc) as last_is_newsletter_daily
,last_value(is_newsletter_weekly) over (partition by user_id, reporting_month order by event_date asc) as last_is_newsletter_weekly
,last_value(is_newsletter_special) over (partition by user_id, reporting_month order by event_date asc) as last_is_newsletter_special
, last_value(is_inviter) over (partition by user_id, reporting_month order by event_date asc) as last_is_inviter
, last_value(customer_access_tier) over (partition by user_id, reporting_month order by event_date asc) as last_customer_access_tier
, last_value(customer_type) over (partition by user_id, reporting_month order by event_date asc) as last_customer_type
from base a 
)

select 
max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
, cast(date_trunc('month', event_date) as timestamp) as reporting_month
,user_id
,max(customer_country_code) as customer_country_code
,max(application_environment) as application_environment
,max(customer_marketing_channel) as customer_marketing_channel
,max(is_activated_account) as is_activated_account
,max(cohort_timestamp_utc) as cohort_timestamp_utc
,max(user_days_since_registration) as user_days_since_registration
,max(user_days_since_first_purchase) as user_days_since_first_purchase
,max(user_days_since_activation) as user_days_since_activation
,max(last_customer_segment) as customer_segment
,max(last_user_club) as user_club
,max(with_app) as with_app
,max(with_web) as with_web
,max(last_is_newsletter_daily) as is_newsletter_daily
,max(last_is_newsletter_weekly) as is_newsletter_weekly
,max(last_is_newsletter_special) as is_newsletter_special
,max(last_is_inviter) as is_inviter
,max(last_customer_access_tier) as customer_access_tier
,max(last_customer_type) as customer_type
,count(distinct event_date) as visit_days_per_month

, SUM(unique_stories_click_per_session)                 AS unique_stories_click_per_session
, SUM(sessions_w_addtocart)                             AS sessions_w_addtocart
, SUM(count_addtocarts)                                 AS count_addtocarts
, SUM(sessions_w_view_cart)                             AS sessions_w_view_cart
, SUM(sessions_w_home_pageview)                         AS sessions_w_home_pageview
, SUM(unique_itemid_view_per_session)                   AS unique_itemid_view_per_session
, SUM(sessions_w_recommendation_views)                  AS sessions_w_recommendation_views
, SUM(sessions_w_invitations_sent)                      AS sessions_w_invitations_sent
, SUM(count_storieslist_pageviews)                      AS count_storieslist_pageviews
, SUM(count_categorylist_pageviews)                     AS count_categorylist_pageviews
, SUM(count_searchlist_pageviews)                       AS count_searchlist_pageviews
, SUM(count_designerlist_pageviews)                     AS count_designerlist_pageviews
, SUM(count_wishlist_pageviews)                         AS count_wishlist_pageviews
, SUM(count_diamondlist_pageviews)                      AS count_diamondlist_pageviews
, SUM(sessions_w_storieslist_to_pdp)                    AS sessions_w_storieslist_to_pdp
, SUM(sessions_w_categorylist_to_pdp)                   AS sessions_w_categorylist_to_pdp
, SUM(sessions_w_searchlist_to_pdp)                     AS sessions_w_searchlist_to_pdp
, SUM(sessions_w_designerlist_to_pdp)                   AS sessions_w_designerlist_to_pdp
, SUM(sessions_w_diamondlist_to_pdp)                    AS sessions_w_diamondlist_to_pdp
, SUM(sessions_w_addtowishlist)                         AS sessions_w_addtowishlist
, SUM(count_addtowishlists)                             AS count_addtowishlists
, SUM(sessions_w_view_shipping)                         AS sessions_w_view_shipping
, SUM(sessions_w_view_summary)                          AS sessions_w_view_summary
, SUM(sessions_w_click_purchase)                        AS sessions_w_click_purchase
, SUM(sessions_w_purchase)                              AS sessions_w_purchase
, SUM(count_transactions)                               AS count_transactions
, SUM(count_pagescreen_views)                           AS count_pagescreen_views
, SUM(count_productclicks)                              AS count_productclicks
, SUM(count_productclicks_stories)                      AS count_productclicks_stories
, SUM(count_productclicks_designer)                     AS count_productclicks_designer
, SUM(count_productclicks_search)                       AS count_productclicks_search
, SUM(count_productclicks_category)                     AS count_productclicks_category
, SUM(count_productclicks_diamond)                      AS count_productclicks_diamond
, SUM(sessions_w_add_favourite_designer)                AS sessions_w_add_favourite_designer
, SUM(sessions_w_remove_favourite_designer)             AS sessions_w_remove_favourite_designer
, SUM(unique_product_impressions_per_session)           AS unique_product_impressions_per_session
, SUM(unique_product_impressions_stories_per_session)   AS unique_product_impressions_stories_per_session
, SUM(unique_product_impressions_designers_per_session) AS unique_product_impressions_designers_per_session
, SUM(unique_product_impressions_search_per_session)    AS unique_product_impressions_search_per_session
, SUM(unique_product_impressions_category_per_session)  AS unique_product_impressions_category_per_session
, SUM(unique_product_impressions_diamond_per_session)   AS unique_product_impressions_diamond_per_session
, SUM(count_sessions)                                   AS count_sessions
, sum(count_diamond_article_seeall_clicks)              AS count_diamond_article_seeall_clicks
, sum(count_diamond_article_slider_productclicks)       AS count_diamond_article_slider_productclicks
, sum(total_session_time_seconds)                       AS total_session_time_seconds

from 
base2
group by 
2,3