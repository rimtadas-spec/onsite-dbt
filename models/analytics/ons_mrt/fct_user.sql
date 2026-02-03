
{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level5"],
	    on_schema_change='append_new_columns',
    )
}}



-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}



with 
daily_base as 
(SELECT
    a.user_id
    --a.application_environment as applicationEnvironment,
    , a.event_date
    , count(distinct case when lower(a.application_environment) like '%app%' then a.user_id end) as with_app
    , count(distinct case when lower(a.application_environment) like '%web%' then a.user_id end) as with_web

    --should we leave these out completely and only rely on dat core table? is there a need for coalesce with tracking?

    , max(lower(user_club)) as user_club
    --max(application_country) as applicationCountry,
    --max(date(customer_registration_initiation_timestamp_utc)) as userRegistrationDate,
    --max(user_registration_channel) as userRegistrationChannel,
    --max(user_registration_source_acquisition) as userRegistrationSource_acquisition,


    , sum(unique_storiesclick) as unique_stories_click_per_session
    , count(distinct case when count_addtocarts>0 then b.session_id_adj end) as sessions_w_addtocart
    , sum(count_addtocarts) as count_addtocarts
    , count(distinct case when count_view_cart_events>0 then b.session_id_adj end) as sessions_w_view_cart
    , sum(count_transactions) as count_transactions

    , count(distinct case when count_home_views>0 then b.session_id_adj end) as sessions_w_home_pageview

    , sum(unique_itemid_view) as unique_itemid_view_per_session

    , count(distinct case when count_recommendation_views>0 then b.session_id_adj end) as sessions_w_recommendation_views
    , count(distinct case when count_invitations_sent>0 then b.session_id_adj end) as sessions_w_invitations_sent

    , sum(count_stories_views) as count_storieslist_pageviews
    , sum(count_category_views) as count_categorylist_pageviews
    , sum(count_search_views) as count_searchlist_pageviews
    , sum(count_designer_views) as count_designerlist_pageviews
    , sum(count_wishlist_views) as count_wishlist_pageviews
    , sum(count_diamond_views) as count_diamondlist_pageviews

    , count(distinct case when count_productclicks_stories>0 and count_impressions_stories>0 then b.session_id_adj end) as sessions_w_storieslist_to_pdp
    , count(distinct case when count_productclicks_search>0 and count_impressions_search>0 then b.session_id_adj end) as sessions_w_searchlist_to_pdp
    , count(distinct case when count_productclicks_category>0 and count_impressions_category>0 then b.session_id_adj end) as sessions_w_categorylist_to_pdp
    , count(distinct case when count_productclicks_designer>0 and count_impressions_designers>0 then b.session_id_adj end) as sessions_w_designerlist_to_pdp
    , count(distinct case when count_productclicks_diamond>0 and count_impressions_diamond>0 then b.session_id_adj end) as sessions_w_diamondlist_to_pdp
---
--Not needed in User metrics table, only in session metrics
    --count(distinct case when with_home_to_stories_click then b.session_id_adj end) as unique_home_to_stories_PL,
    --count(distinct case when with_home_to_category_click then b.session_id_adj end) as unique_home_to_category_PL,
    --count(distinct case when with_home_to_search_click then b.session_id_adj end) as unique_home_to_search_PL,
    --count(distinct case when with_home_to_designer_click then b.session_id_adj end) as unique_home_to_designer_PL,


    , count(distinct case when count_addtowishlists>0 then b.session_id_adj end) as sessions_w_addtowishlist
    , sum(count_addtowishlists) as count_addtowishlists

    , count(distinct case when count_view_shipping_events>0 then b.session_id_adj end) as sessions_w_view_shipping
    , count(distinct case when count_view_summary_events>0 then b.session_id_adj end) as sessions_w_view_summary
    , count(distinct case when count_click_purchase_events>0 then b.session_id_adj end) as sessions_w_click_purchase
    , count(distinct case when count_purchase_events>0 then b.session_id_adj end) as sessions_w_purchase

    , sum(coalesce(count_screen_views,0) + coalesce(count_page_views,0)) as count_pagescreen_views

    , count(distinct a.session_id_adj) as count_sessions
--not needed in user metrics
    --count(distinct case when with_homeonly then b.session_id_adj end) as unique_homeonly,
    , sum(count_productclicks) as count_productclicks
    , sum(count_productclicks_stories) as count_productclicks_stories
    , sum(count_productclicks_designer) as count_productclicks_designer
    , sum(count_productclicks_search) as count_productclicks_search
    , sum(count_productclicks_category) as count_productclicks_category
    , sum(count_productclicks_diamond) as count_productclicks_diamond

    , count(distinct case when count_add_favourite_designer_events>0 then b.session_id_adj end) as sessions_w_add_favourite_designer
    , count(distinct case when count_remove_favourite_designer_events>0 then b.session_id_adj end) as sessions_w_remove_favourite_designer
    , sum(count_diamond_article_seeall_clicks) as count_diamond_article_seeall_clicks
    , sum(count_diamond_article_slider_productclicks) as count_diamond_article_slider_productclicks

    FROM {{ ref('dim_ga_sessions') }}  a
    left join {{ ref('fct_ga_sessions') }} b 
    on a.event_date = b.event_date
    and a.session_id = b.session_id
    and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    and b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    and a.user_id is not null
    group by a.user_id,
    a.event_date
)

-- Get product_impressions

, product_impressions as (
    select user_id
    , event_date
    , sum(unique_product_impressions) as unique_product_impressions_per_session
    , sum(unique_product_impressions_stories) as unique_product_impressions_stories_per_session
    , sum(unique_product_impressions_designers) as unique_product_impressions_designers_per_session
    , sum(unique_product_impressions_search) as unique_product_impressions_search_per_session
    , sum(unique_product_impressions_category) as unique_product_impressions_category_per_session
    , sum(unique_product_impressions_diamond) as unique_product_impressions_diamond_per_session
    from {{ ref('dt_product_impressions') }}  a 
    where 1=1 
    and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    group by user_id , event_date 
    ) 

-- Get info from dat core (dimensions)
,dat_core_accounts as (
    select a.customer_id
    , a.ga_customer_id
    , a.hyb_customer_id
    ,  a.customer_country_code 
    , cast ( at_timezone ( with_timezone (customer_registration_initiation_timestamp, 'Europe/Berlin'), 'UTC')as timestamp (6)) as customer_registration_initiation_timestamp_utc
    , cast ( at_timezone ( with_timezone (customer_activation_timestamp, 'Europe/Berlin'), 'UTC')as timestamp (6)) as customer_activation_timestamp_utc
    ,  CASE
        WHEN customer_subchannel_mapped = 'viral' THEN 'viral'
        WHEN customer_subchannel_mapped IN ('facebook', 'snapchat', 'youtube', 'pinterest', 'tiktok', 'instagram') THEN 'paid_social'
        ELSE 'others' end as customer_marketing_channel
    , is_activated_account
    , b.cohort_timestamp_utc
    , is_newsletter_daily 
    , is_newsletter_weekly 
    , is_newsletter_special 
    from {{ source('dat_core', 'dim_customer') }} a 
    left join 
    (select ga_customer_id
    , cast(min(( cast ( at_timezone ( with_timezone (cohort_timestamp, 'Europe/Berlin'), 'UTC')as timestamp (6))))as timestamp(6)) as cohort_timestamp_utc
    from  {{ source('dat_core', 'fct_customer_first_cohort') }}
    where 1=1 
    and cohort_timestamp is not null
    group by 1
    ) b on a.ga_customer_id = b.ga_customer_id
)
, cust_data as (
	select a.*, ga_customer_id
	from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
	left join
	 {{ source('dat_core', 'dim_customer') }} b
	on a.webshop_customer_id = b.hyb_customer_id
	and (report_date between date( {{ start_date }} ) and date( {{ end_date }}))
), 
inviter_flag as 
(
    select inviter_hyb_customer_id, min(date(customer_created_webshop)) as first_invitee_date
    from  {{ source('dat_core', 'dim_customer') }} 
    where inviter_hyb_customer_id is not null
    group by 1
)
, session_duration as (
    select event_date
    , user_id
    , sum(date_diff('second', start_timestamp_utc, last_timestamp_utc)) as total_session_time_seconds
    from {{ ref('dim_user_session') }} 
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)

select distinct
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, a.event_date
, a.user_id
--,acc.hyb_customer_id
--,acc.customer_id
, acc.customer_country_code
, 'total' as application_environment
, acc.customer_registration_initiation_timestamp_utc
, DATE_DIFF('day', date(customer_registration_initiation_timestamp_utc), a.event_date) as user_days_since_registration
, case when customer_registration_initiation_timestamp_utc is null then 'unknown'
    when year(customer_registration_initiation_timestamp_utc) <= 2022 then '2022 and before'
     else cast(year(customer_registration_initiation_timestamp_utc) as varchar) end as user_registration_year
, DATE_DIFF('day', date(cohort_timestamp_utc), a.event_date) as user_days_since_first_purchase
, DATE_DIFF('day', date(customer_activation_timestamp_utc), a.event_date) as user_days_since_activation
, acc.customer_activation_timestamp_utc
, acc.customer_marketing_channel
, acc.is_activated_account
, acc.cohort_timestamp_utc

, coalesce(case when segm.customer_segment in ('SUPER_F', 'Super F') then 'Super F' else segm.customer_segment end, 'undefined') as customer_segment

, coalesce(case when vip.status_group is null then 'na'
            when vip.status_group !='nostatus' then vip.status_group
            else 'na' end, 'na') 
        as user_club


, a.with_app
, a.with_web
, unique_stories_click_per_session
, sessions_w_addtocart
, count_addtocarts
, sessions_w_view_cart

, sessions_w_home_pageview

, unique_itemid_view_per_session

, sessions_w_recommendation_views
, sessions_w_invitations_sent

, count_storieslist_pageviews
, count_categorylist_pageviews
, count_searchlist_pageviews
, count_designerlist_pageviews
, count_wishlist_pageviews
, count_diamondlist_pageviews

, sessions_w_storieslist_to_pdp
, sessions_w_categorylist_to_pdp
, sessions_w_searchlist_to_pdp
, sessions_w_designerlist_to_pdp
, sessions_w_diamondlist_to_pdp

, sessions_w_addtowishlist
, count_addtowishlists

, sessions_w_view_shipping
, sessions_w_view_summary
, sessions_w_click_purchase
, sessions_w_purchase
, count_transactions

, count_pagescreen_views

, count_productclicks
, count_productclicks_stories
, count_productclicks_designer
, count_productclicks_search
, count_productclicks_category
, count_productclicks_diamond

, sessions_w_add_favourite_designer
, sessions_w_remove_favourite_designer

, imp.unique_product_impressions_per_session
, imp.unique_product_impressions_stories_per_session
, imp.unique_product_impressions_designers_per_session
, imp.unique_product_impressions_search_per_session
, imp.unique_product_impressions_category_per_session
, imp.unique_product_impressions_diamond_per_session 

, a.count_sessions

, a.count_diamond_article_seeall_clicks
, a.count_diamond_article_slider_productclicks
, is_newsletter_daily 
, is_newsletter_weekly 
, is_newsletter_special 
, case when inv.inviter_hyb_customer_id is not null then true else false end as is_inviter
, case
            when seg.customer_ranking_percentile >= 0.97 then 0
            when seg.customer_segment in ('F', 'SUPER_F', 'Super F') then 1
            when seg.customer_ranking_percentile >0 then 2
            else null
        end as customer_access_tier
, coalesce(ltm_seg.customer_type, 'no customer') as customer_type
, sd.total_session_time_seconds

from daily_base a 
left join product_impressions imp on a.user_id = imp.user_id and a.event_date = imp.event_date 
left join dat_core_accounts acc on a.user_id = acc.ga_customer_id
left join {{ ref('dim_customer_segment') }}  segm on acc.hyb_customer_id = segm.hyb_customer_id
and a.event_date >= DATE(dbt_valid_from) AND a.event_date < DATE(dbt_valid_to)
left join cust_data vip on a.user_id = vip.ga_customer_id 
and a.event_date = vip.report_date
left join inviter_flag inv on acc.hyb_customer_id = inv.inviter_hyb_customer_id
and a.event_date >= inv.first_invitee_date
left join {{ source('dat_demand_mrt', 'fct_customer_segmentation_snapshot') }} seg
on acc.hyb_customer_id = seg.hyb_customer_id
and a.event_date >= date(seg.dbt_valid_from) and a.event_date < date(coalesce(seg.dbt_valid_to, date'9999-12-31')) 
left join {{ ref('dt_ltm_customer_flag') }} ltm_seg
on acc.hyb_customer_id = ltm_seg.hyb_customer_id
and a.event_date = ltm_seg.report_date
left join session_duration sd
on a.user_id = sd.user_id
and a.event_date = sd.event_date