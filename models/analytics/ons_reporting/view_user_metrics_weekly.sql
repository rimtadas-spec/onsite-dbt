{{
    config(
      unique_key='reporting_week',
      properties={"partitioning": "ARRAY['reporting_week']"},
	    on_schema_change='append_new_columns',
      tags=["level7", "starburst"],
    )
}}



-- set date variables
    -- start date is calculated as the beginning of the week as of run_date - 43 and then as the beginning of the respective week.
{% set start_date = "date_trunc('week', date(" ~ var("start_dt_43") ~ "))" %}
{% set end_date = var("end_dt_1") %}



with weekly_user_metrics as (   
select 
reporting_week
, coalesce(customer_country_code, 'undefined') as customer_country_code
, coalesce(application_environment, 'na') as application_environment
, coalesce(customer_marketing_channel, 'others') as customer_marketing_channel

,case 
    when user_days_since_registration is null then 'n/a'
    when user_days_since_registration <= 7   then '0-7'
    when user_days_since_registration <= 30  then '8-30'
    when user_days_since_registration <= 180 then '31-180'
    when user_days_since_registration > 180  then '>180'
    end 
as user_days_since_registration_group
-- ,case 
--     when user_days_since_first_purchase is null then 'n/a'
--     when user_days_since_first_purchase <= 7   then '0-7'
--     when user_days_since_first_purchase <= 30  then '8-30'
--     when user_days_since_first_purchase <= 180 then '31-180'
--     when user_days_since_first_purchase > 180  then '>180'
--     end 
-- as user_days_since_first_purchase_group

,case 
    when user_days_since_activation is null then 'n/a'
    when user_days_since_activation <= 7   then '0-7'
    when user_days_since_activation <= 30  then '8-30'
    when user_days_since_activation <= 180 then '31-180'
    when user_days_since_activation > 180  then '>180'
    end 
as user_days_since_activation_group
, coalesce(customer_segment, 'undefined') as customer_segment
, coalesce(user_club, 'na') as user_club
, coalesce(is_newsletter_daily, false) as is_newsletter_daily
, coalesce(is_newsletter_weekly, false) as is_newsletter_weekly
, coalesce(is_newsletter_special, false) as is_newsletter_special
, coalesce(is_inviter, false) as is_inviter
, coalesce(cast(customer_access_tier as varchar), 'na') as customer_access_tier
, coalesce(customer_type, 'no customer') as customer_type

, case when with_app>0 then 1 else 0 end as with_app
, case when with_web>0 then 1 else 0 end as with_web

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

-- calculate cohort year grouping dimension
, case when cohort_timestamp_utc is null then 'non-buyers'
       when year(cohort_timestamp_utc) <= 2020 then '2020 or before'
       else cast(year(cohort_timestamp_utc) as varchar)
  end as cohort_year
, 'na' as cohort_age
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
, SUM(total_session_time_seconds)                      AS total_session_time_seconds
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
where reporting_week between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28
)
, user_backend_base as (
select *
     , cast(date_trunc('week', report_date) as timestamp) as reporting_week 
     , last_value(customer_segment) over w1 as last_customer_segment
     , last_value(user_club) over w1 as last_user_club
     , last_value(is_newsletter_daily) over w1 as last_is_newsletter_daily
     , last_value(is_newsletter_weekly) over w1 as last_is_newsletter_weekly
     , last_value(is_newsletter_special) over w1 as last_is_newsletter_special
     , last_value(is_inviter) over w1 as last_is_inviter
     , last_value(customer_access_tier) over w1 as last_customer_access_tier
     , last_value(customer_type) over w1 as last_customer_type
	 , last_value(user_days_since_registration_group) over w1 as last_user_days_since_registration_group
	 -- , last_value(user_days_since_first_purchase_group) over w1 as last_user_days_since_first_purchase_group
	 , last_value(user_days_since_activation_group) over w1 as last_user_days_since_activation_group
     , first_value( cast( at_timezone( with_timezone(cohort_timestamp, 'Europe/Berlin'), 'UTC') as timestamp (6))) over w1 as first_cohort_timestamp_utc
from {{ ref('fct_user_backend') }}
where date_trunc('week', report_date) between date( {{ start_date }} ) and date( {{ end_date }})
window w1 as (partition by hyb_customer_id, date_trunc('week', report_date) order by report_date asc ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
)
, weekly_user_metrics_backend as (
    select 
    reporting_week
    , coalesce(customer_country_code, 'undefined') as customer_country_code
    , coalesce(application_environment, 'na') as application_environment
    , coalesce(customer_marketing_channel, 'others') as customer_marketing_channel
    , coalesce(last_user_days_since_registration_group, 'n/a') as user_days_since_registration_group
    -- , coalesce(last_user_days_since_first_purchase_group, 'n/a') as user_days_since_first_purchase_group
    , coalesce(last_user_days_since_activation_group, 'n/a') as user_days_since_activation_group
    , coalesce(last_customer_segment, 'undefined') as customer_segment
    , coalesce(last_user_club, 'na') as user_club
    , coalesce(last_is_newsletter_daily, false) as is_newsletter_daily
    , coalesce(last_is_newsletter_weekly, false) as is_newsletter_weekly
    , coalesce(last_is_newsletter_special, false) as is_newsletter_special
    , coalesce(last_is_inviter, false) as is_inviter
    , coalesce(cast(last_customer_access_tier as varchar), 'na') as customer_access_tier
    , coalesce(last_customer_type, 'no customer') as customer_type
-- Flags, which are all set to false as they are only meant for onsite metrics and not for backend data
    , case when with_app then 1 else 0 end as with_app
    , case when with_web then 1 else 0 end as with_web
    , coalesce(with_productclick, false) as with_productclick
    , coalesce(with_productview, false) as with_productview
    , coalesce(with_3_or_more_productview, false) as with_3_or_more_productview 

    , coalesce(with_a2c, false) as with_a2c
    , coalesce(with_a2w, false) as with_a2w
    , coalesce(with_view_cart, false) as with_view_cart
    , coalesce(with_transaction, false) as with_transaction
    , coalesce(with_checkout_shipping, false) as with_checkout_shipping
    , coalesce(with_checkout_summary, false) as with_checkout_summary
    , coalesce(is_bouncer, false) as is_bouncer
    -- calculate cohort year grouping dimension
    , case when first_cohort_timestamp_utc is null then 'non-buyers'
           when year(first_cohort_timestamp_utc) <= 2020 then '2020 or before'
           else cast(year(first_cohort_timestamp_utc) as varchar)
      end as cohort_year
    , 'na' as cohort_age    
    -- , sum(case when rk_week = 1 then 1 end) as users_backend -- why is this calculated like this rather than a count distinct?
    , count(distinct hyb_customer_id) as users_backend
    , sum(case when rk_week_desc = 1 and fullweek_to_nextlogin=1 then 1 end) as users_backend_returning
    from user_backend_base
    group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28
)
, nmv_backend_base as (
    select *
    , cast(date_trunc('week', order_date) as timestamp) as reporting_week 
    , last_value(customer_segment) over w1 as last_customer_segment
    , last_value(user_club) over w1 as last_user_club
    , last_value(is_newsletter_daily) over w1 as last_is_newsletter_daily
    , last_value(is_newsletter_weekly) over w1 as last_is_newsletter_weekly
    , last_value(is_newsletter_special) over w1 as last_is_newsletter_special
    , last_value(is_inviter) over w1 as last_is_inviter
    , last_value(customer_access_tier) over w1 as last_customer_access_tier
    , last_value(customer_type) over w1 as last_customer_type
	, last_value(user_days_since_registration_group) over w1 as last_user_days_since_registration_group
	, last_value(user_days_since_first_purchase_group) over w1 as last_user_days_since_first_purchase_group
	, last_value(user_days_since_activation_group) over w1 as last_user_days_since_activation_group	
    , first_value( cast( at_timezone( with_timezone(cohort_timestamp, 'Europe/Berlin'), 'UTC') as timestamp (6))) over w1 as first_cohort_timestamp_utc
    from {{ ref('fct_nmv_backend') }} 
    where date_trunc('week', order_date) between date( {{ start_date }} ) and date( {{ end_date }})
	window w1 as (partition by hyb_customer_id, date_trunc('week', order_date) order by order_date asc ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
)
, weekly_nmv_metrics_backend as (
select 
    reporting_week
    , coalesce(customer_country_code, 'undefined') as customer_country_code
    , coalesce(application_environment, 'na') as application_environment
    , coalesce(customer_marketing_channel, 'others') as customer_marketing_channel
    , coalesce(last_user_days_since_registration_group, 'n/a') as user_days_since_registration_group
    -- , coalesce(last_user_days_since_first_purchase_group, 'n/a') as user_days_since_first_purchase_group
    , coalesce(last_user_days_since_activation_group, 'n/a') as user_days_since_activation_group
    , coalesce(last_customer_segment, 'undefined') as customer_segment
    , coalesce(last_user_club, 'na') as user_club
    , coalesce(last_is_newsletter_daily, false) as is_newsletter_daily
    , coalesce(last_is_newsletter_weekly, false) as is_newsletter_weekly
    , coalesce(last_is_newsletter_special, false) as is_newsletter_special
    , coalesce(last_is_inviter, false) as is_inviter
    , coalesce(cast(last_customer_access_tier as varchar), 'na') as customer_access_tier
    , coalesce(last_customer_type, 'no customer') as customer_type
    -- Flags, which are all set to false as they are only meant for onsite metrics and not for backend data 
    , max(with_app) as with_app
    , max(with_web) as with_web
    , coalesce(with_productclick, false) as with_productclick
    , coalesce(with_productview, false) as with_productview
    , coalesce(with_3_or_more_productview, false) as with_3_or_more_productview 
    , coalesce(with_a2c, false) as with_a2c
    , coalesce(with_a2w, false) as with_a2w
    , coalesce(with_view_cart, false) as with_view_cart
    , coalesce(with_transaction, false) as with_transaction
    , coalesce(with_checkout_shipping, false) as with_checkout_shipping
    , coalesce(with_checkout_summary, false) as with_checkout_summary
    , coalesce(is_bouncer, false) as is_bouncer
    -- calculate cohort year grouping dimension
    , case when first_cohort_timestamp_utc is null then 'non-buyers'
           when year(first_cohort_timestamp_utc) <= 2020 then '2020 or before'
           else cast(year(first_cohort_timestamp_utc) as varchar)
      end as cohort_year
    , case 
            when orders > 0 then 
                case
                    when year(reporting_week) - year(first_cohort_timestamp_utc) <= 6 then
                        cast(year(reporting_week) - year(first_cohort_timestamp_utc) as varchar)
                    else 
                        'older'
                end
            else 'na'
          end as cohort_age
    , sum(amt_nmv_anticipated) as amt_nmv_anticipated
    , sum(amt_pc_2_reported_anticipated) as amt_pc_2_reported_anticipated
    , sum(amt_nmv_before_return) as amt_nmv_before_return
    , sum(orders) as orders
    , sum(qty_items_ordered) as qty_items_ordered
    , sum(qty_items_sold) as qty_items_sold
    , count(distinct hyb_customer_id) as buyers
from nmv_backend_base
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,17,18,19,20,21,22,23,24,25,26,27,28
)
, join_key_base as (
select reporting_week
    , customer_country_code
    , application_environment
    , customer_marketing_channel
    , user_days_since_registration_group
    -- , user_days_since_first_purchase_group
    , user_days_since_activation_group
    , customer_segment
    , user_club
    , is_newsletter_daily
    , is_newsletter_weekly
    , is_newsletter_special
    , is_inviter
    , customer_access_tier
    , customer_type
    , with_app
    , with_web
    , with_productclick
    , with_productview
    , with_3_or_more_productview
    , with_a2c
    , with_a2w
    , with_view_cart
    , with_transaction
    , with_checkout_shipping
    , with_checkout_summary
    , is_bouncer
    , cohort_year
    , cohort_age
from weekly_user_metrics

union distinct

select reporting_week
    , customer_country_code
    , application_environment
    , customer_marketing_channel
    , user_days_since_registration_group
    -- , user_days_since_first_purchase_group
    , user_days_since_activation_group
    , customer_segment
    , user_club
    , is_newsletter_daily
    , is_newsletter_weekly
    , is_newsletter_special
    , is_inviter
    , customer_access_tier
    , customer_type
    , with_app
    , with_web
    , with_productclick
    , with_productview
    , with_3_or_more_productview
    , with_a2c
    , with_a2w
    , with_view_cart
    , with_transaction
    , with_checkout_shipping
    , with_checkout_summary
    , is_bouncer
    , cohort_year
    , cohort_age
from weekly_user_metrics_backend

union distinct 

select reporting_week
    , customer_country_code
    , application_environment
    , customer_marketing_channel
    , user_days_since_registration_group
    -- , user_days_since_first_purchase_group
    , user_days_since_activation_group
    , customer_segment
    , user_club
    , is_newsletter_daily
    , is_newsletter_weekly
    , is_newsletter_special
    , is_inviter
    , customer_access_tier
    , customer_type
    , with_app
    , with_web
    , with_productclick
    , with_productview
    , with_3_or_more_productview
    , with_a2c
    , with_a2w
    , with_view_cart
    , with_transaction
    , with_checkout_shipping
    , with_checkout_summary
    , is_bouncer
    , cohort_year
    , cohort_age
from weekly_nmv_metrics_backend
)
select max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
, CAST(format_datetime(a.reporting_week, 'yyyyMMdd') AS INTEGER) as reporting_week_id
, a.reporting_week
, a.customer_country_code
, a.application_environment
, a.customer_marketing_channel
, a.user_days_since_registration_group
-- , a.user_days_since_first_purchase_group
, a.user_days_since_activation_group
, a.customer_segment
, a.user_club
, a.is_newsletter_daily
, a.is_newsletter_weekly
, a.is_newsletter_special
, a.is_inviter
, a.customer_access_tier
, a.customer_type
, a.with_app
, a.with_web
, a.with_productclick
, a.with_productview
, a.with_3_or_more_productview
, a.with_a2c
, a.with_a2w
, a.with_view_cart
, a.with_transaction
, a.with_checkout_shipping
, a.with_checkout_summary
, a.is_bouncer
, a.cohort_year
, a.cohort_age
, max(b.visit_days_per_week)                             AS visit_days_per_week
, max(b.unique_stories_click_per_session)                AS unique_stories_click_per_session
, max(b.sessions_w_addtocart)                            AS sessions_w_addtocart
, max(b.count_addtocarts)                                AS count_addtocarts
, max(b.sessions_w_view_cart)                            AS sessions_w_view_cart
, max(b.sessions_w_home_pageview)                        AS sessions_w_home_pageview
, max(b.unique_style_detail_view_per_session)            AS unique_style_detail_view_per_session
, max(b.sessions_w_recommendation_views)                 AS sessions_w_recommendation_views
, max(b.sessions_w_invitations_sent)                     AS sessions_w_invitations_sent
, max(b.count_storieslist_pageviews)                     AS count_storieslist_pageviews
, max(b.count_categorylist_pageviews)                    AS count_categorylist_pageviews
, max(b.count_searchlist_pageviews)                      AS count_searchlist_pageviews
, max(b.count_designerlist_pageviews)                    AS count_designerlist_pageviews
, max(b.count_wishlist_pageviews)                        AS count_wishlist_pageviews
, max(b.count_diamondlist_pageviews)                     AS count_diamondlist_pageviews
, max(b.sessions_w_storieslist_to_pdp)                   AS sessions_w_storieslist_to_pdp
, max(b.sessions_w_categorylist_to_pdp)                  AS sessions_w_categorylist_to_pdp
, max(b.sessions_w_searchlist_to_pdp)                    AS sessions_w_searchlist_to_pdp
, max(b.sessions_w_designerlist_to_pdp)                  AS sessions_w_designerlist_to_pdp
, max(b.sessions_w_diamondlist_to_pdp)                   AS sessions_w_diamondlist_to_pdp
, max(b.sessions_w_addtowishlist)                        AS sessions_w_addtowishlist
, max(b.count_addtowishlists)                            AS count_addtowishlists
, max(b.sessions_w_view_shipping)                        AS sessions_w_view_shipping
, max(b.sessions_w_view_summary)                         AS sessions_w_view_summary
, max(b.sessions_w_click_purchase)                       AS sessions_w_click_purchase
, max(b.sessions_w_purchase)                             AS sessions_w_purchase
, max(b.count_transactions)                              AS count_transactions
, max(b.count_pagescreen_views)                          AS count_pagescreen_views
, max(b.count_productclicks)                             AS count_productclicks
, max(b.count_productclicks_stories)                     AS count_productclicks_stories
, max(b.count_productclicks_designer)                    AS count_productclicks_designer
, max(b.count_productclicks_search)                      AS count_productclicks_search
, max(b.count_productclicks_category)                    AS count_productclicks_category
, max(b.count_productclicks_diamond)                     AS count_productclicks_diamond
, max(b.sessions_w_add_favourite_designer)               AS sessions_w_add_favourite_designer
, max(b.sessions_w_remove_favourite_designer)            AS sessions_w_remove_favourite_designer
, max(b.unique_style_impressions_per_session)            AS unique_style_impressions_per_session
, max(b.unique_style_impressions_stories_per_session)    AS unique_style_impressions_stories_per_session
, max(b.unique_style_impressions_designers_per_session)  AS unique_style_impressions_designers_per_session
, max(b.unique_style_impressions_search_per_session)     AS unique_style_impressions_search_per_session
, max(b.unique_style_impressions_category_per_session)   AS unique_style_impressions_category_per_session
, max(b.unique_style_impressions_diamond_per_session)    AS unique_style_impressions_diamond_per_session
, max(b.total_session_time_seconds)                      AS total_session_time_seconds
, max(b.count_sessions)                                  AS count_sessions
, max(b.users)                                           AS users
, max(b.users_w_productview)                             AS users_w_productview
, max(b.users_w_storiesclick)                            AS users_w_storiesclick
, max(b.users_w_a2c)                                     AS users_w_a2c
, max(b.users_w_a2w)                                     AS users_w_a2w
, max(b.users_w_a2c_or_a2w)                              AS users_w_a2c_or_a2w
, max(b.users_w_transaction)                             AS users_w_transaction
, max(b.users_w_recommendation_view)                     AS users_w_recommendation_view
, max(b.users_w_3_or_more_productviews)                  AS users_w_3_or_more_productviews
, max(b.users_w_view_shipping)                           AS users_w_view_shipping
, max(b.users_w_view_summary)                            AS users_w_view_summary
, max(b.users_w_click_purchase)                          AS users_w_click_purchase
, max(b.users_w_purchase)                                AS users_w_purchase
, max(b.users_w_recommendation_visit)                    AS users_w_recommendation_visit
, max(b.users_w_invitation_sent)                         AS users_w_invitation_sent
, max(b.users_w_PL_stories)                              AS users_w_PL_stories
, max(b.users_w_PL_category)                             AS users_w_PL_category
, max(b.users_w_PL_search)                               AS users_w_PL_search
, max(b.users_w_PL_designer)                             AS users_w_PL_designer
, max(b.users_w_PL)                                      AS users_w_PL
, max(b.users_w_add_favourite_designer)                  AS users_w_add_favourite_designer
, max(b.users_w_remove_favourite_designer)               AS users_w_remove_favourite_designer
, max(b.users_w_PL_diamond)                              AS users_w_PL_diamond
, max(b.users_w_diamond_article_interaction)             AS users_w_diamond_article_interaction
, max(c.users_backend)                                   AS users_backend
, max(c.users_backend_returning)                         AS users_backend_returning
, max(d.amt_nmv_anticipated)                             AS amt_nmv_anticipated
, max(d.amt_pc_2_reported_anticipated)                   AS amt_pc_2_reported_anticipated
, max(d.amt_nmv_before_return)                           AS amt_nmv_before_return
, max(d.orders)                                          AS orders
, max(d.qty_items_ordered)                               AS qty_items_ordered
, max(d.qty_items_sold)                                  AS qty_items_sold
, max(d.buyers)                                          AS buyers

from join_key_base a

left join weekly_user_metrics b
on a.reporting_week = b.reporting_week
and a.customer_country_code = b.customer_country_code
and a.application_environment = b.application_environment
and a.customer_marketing_channel = b.customer_marketing_channel
and a.user_days_since_registration_group = b.user_days_since_registration_group
-- and a.user_days_since_first_purchase_group = b.user_days_since_first_purchase_group
and a.user_days_since_activation_group = b.user_days_since_activation_group
and a.customer_segment = b.customer_segment
and a.user_club = b.user_club
and a.is_newsletter_daily = b.is_newsletter_daily
and a.is_newsletter_weekly = b.is_newsletter_weekly
and a.is_newsletter_special = b.is_newsletter_special
and a.is_inviter = b.is_inviter
and a.customer_access_tier = b.customer_access_tier
and a.customer_type = b.customer_type
and a.with_app = b.with_app
and a.with_web = b.with_web
and a.with_productclick = b.with_productclick
and a.with_productview = b.with_productview
and a.with_3_or_more_productview = b.with_3_or_more_productview
and a.with_a2c = b.with_a2c
and a.with_a2w = b.with_a2w
and a.with_view_cart = b.with_view_cart
and a.with_transaction = b.with_transaction
and a.with_checkout_shipping = b.with_checkout_shipping
and a.with_checkout_summary = b.with_checkout_summary
and a.is_bouncer = b.is_bouncer
and a.cohort_year = b.cohort_year
and a.cohort_age = b.cohort_age 

left join weekly_user_metrics_backend c
on a.reporting_week = c.reporting_week
and a.customer_country_code = c.customer_country_code
and a.application_environment = c.application_environment
and a.customer_marketing_channel = c.customer_marketing_channel
and a.user_days_since_registration_group = c.user_days_since_registration_group
-- and a.user_days_since_first_purchase_group = c.user_days_since_first_purchase_group
and a.user_days_since_activation_group = c.user_days_since_activation_group
and a.customer_segment = c.customer_segment
and a.user_club = c.user_club
and a.is_newsletter_daily = c.is_newsletter_daily
and a.is_newsletter_weekly = c.is_newsletter_weekly
and a.is_newsletter_special = c.is_newsletter_special
and a.is_inviter = c.is_inviter
and a.customer_access_tier = c.customer_access_tier
and a.customer_type = c.customer_type
and a.with_app = c.with_app
and a.with_web = c.with_web
and a.with_productclick = c.with_productclick
and a.with_productview = c.with_productview
and a.with_3_or_more_productview = c.with_3_or_more_productview
and a.with_a2c = c.with_a2c
and a.with_a2w = c.with_a2w
and a.with_view_cart = c.with_view_cart
and a.with_transaction = c.with_transaction
and a.with_checkout_shipping = c.with_checkout_shipping
and a.with_checkout_summary = c.with_checkout_summary
and a.is_bouncer = c.is_bouncer
and a.cohort_year = c.cohort_year
and a.cohort_age = c.cohort_age

left join weekly_nmv_metrics_backend d
on a.reporting_week = d.reporting_week
and a.customer_country_code = d.customer_country_code
and a.application_environment = d.application_environment
and a.customer_marketing_channel = d.customer_marketing_channel
and a.user_days_since_registration_group = d.user_days_since_registration_group
-- and a.user_days_since_first_purchase_group = d.user_days_since_first_purchase_group
and a.user_days_since_activation_group = d.user_days_since_activation_group
and a.customer_segment = d.customer_segment
and a.user_club = d.user_club
and a.is_newsletter_daily = d.is_newsletter_daily
and a.is_newsletter_weekly = d.is_newsletter_weekly
and a.is_newsletter_special = d.is_newsletter_special
and a.is_inviter = d.is_inviter
and a.customer_access_tier = d.customer_access_tier
and a.customer_type = d.customer_type
and a.with_app = d.with_app
and a.with_web = d.with_web
and a.with_productclick = d.with_productclick
and a.with_productview = d.with_productview
and a.with_3_or_more_productview = d.with_3_or_more_productview
and a.with_a2c = d.with_a2c
and a.with_a2w = d.with_a2w
and a.with_view_cart = d.with_view_cart
and a.with_transaction = d.with_transaction
and a.with_checkout_shipping = d.with_checkout_shipping
and a.with_checkout_summary = d.with_checkout_summary
and a.is_bouncer = d.is_bouncer
and a.cohort_year = d.cohort_year
and a.cohort_age = d.cohort_age

group by 2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30