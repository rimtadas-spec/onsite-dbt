{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
	    on_schema_change='append_new_columns',
      tags=["level4"],
    )
}}



-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

with new_customer as (
select ga_customer_id
     , cast(min(( cast ( at_timezone ( with_timezone (cohort_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))))as timestamp(6)) as cohort_timestamp_utc
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
--and is_webshop
group by 1
)


, new_account as (
select ga_customer_id
     , customer_country_code
     , cast ( at_timezone ( with_timezone (customer_registration_initiation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_registration_initiation_timestamp_utc
     , cast ( at_timezone ( with_timezone (customer_activation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_activation_timestamp_utc
     , case when customer_vip_level = 'basic' then 'status_group_basic'
            when customer_vip_level = 'silver' then 'status_group_10'
            when customer_vip_level = 'gold' then 'status_group_20'
            when customer_vip_level = 'diamond' then 'status_group_30'
            else 'undefined' end as customer_vip_level
     , is_activated_account
     , case when customer_subchannel_mapped = 'viral' then 'viral'
            when customer_subchannel_mapped in ('influencer', 'podcast')  then 'influencer'
            when customer_subchannel_mapped in ('facebook', 'instagram', 'snapchat', 'tiktok', 'pinterest') then 'paid_social'
            when customer_subchannel_mapped in ('affiliate', 'newsletter', 'print', 'parcelinserts') then 'partnership'
            else 'other'
       end as customer_marketing_channel
from {{ source('dat_core', 'dim_customer') }}

where ga_customer_id is not null
group by 1,2,3,4,5,6,7
) 

    SELECT 
    a.user_id, 
    a.application_environment as applicationEnvironment,
    a.event_date as time_span_first_date,
    a.event_date as report_date, 
    max(customer_vip_level) as userClub,
    count(distinct case when lower(a.application_environment) like '%app%' then a.user_id end) as with_app, 
    count(distinct case when lower(a.application_environment) like '%web%' then a.user_id end) as with_web, 
    max(application_country) as applicationCountry, 
    max(date(customer_registration_initiation_timestamp_utc)) as userRegistrationDate, 
    max(user_registration_channel) as userRegistrationChannel, 
    max(user_registration_source_acquisition) as userRegistrationSource_acquisition,

    sum(count_productclicks) as cnt_productclick, 
    sum(unique_storiesclick) as cnt_campaignclick, 
    sum(count_addtocarts) as cnt_addtocart,
    count(distinct case when count_view_cart_events>0 then b.session_id end) as qty_view_cart,
    sum(count_transactions) as cnt_transactions,

    count(distinct case when count_home_views>0 then b.session_id end) as qty_home,

    sum(count_productviews) as cnt_productview, 

    count(distinct case when count_recommendation_views>0 then b.session_id end)  as qty_recommendation_visit, 
    count(distinct case when count_invitations_sent>0 then b.session_id end)  as qty_invitation_sent, 

    sum(count_stories_views) as cnt_PL_Campaign,
    sum(count_category_views) as cnt_PL_Category,
    sum(count_search_views) as cnt_PL_Search,
    sum(count_designer_views) as cnt_PL_Design,
    sum(count_wishlist_views) as cnt_PL_Wishlist,

    count(distinct case when count_productclicks_stories>0 and count_impressions_stories>0 then b.session_id end) as qty_PL_Campaign_to_PDP,
    count(distinct case when count_productclicks_search>0 and count_impressions_search>0 then b.session_id end) as qty_PL_Search_to_PDP,
    count(distinct case when count_productclicks_category>0 and count_impressions_category>0 then b.session_id end) as qty_PL_Category_to_PDP,
    count(distinct case when count_productclicks_designer>0 and count_impressions_designers>0 then b.session_id end) as qty_PL_Design_to_PDP,



    count(distinct case when with_home_to_stories_click then b.session_id end) as qty_home_to_campaign_PL,
    count(distinct case when with_home_to_category_click then b.session_id end) as qty_home_to_category_PL,
    count(distinct case when with_home_to_search_click then b.session_id end) as qty_home_to_search_PL,
    count(distinct case when with_home_to_designer_click then b.session_id end) as qty_home_to_designer_PL,


    count(distinct case when count_addtowishlists>0 then b.session_id end) as qty_addtowishlist, 
    sum(count_addtowishlists) as cnt_addtowishlist,

    count(distinct case when count_view_shipping_events>0 then b.session_id end) as qty_view_shipping,
    count(distinct case when count_view_summary_events>0 then b.session_id end) as qty_view_summary,
    count(distinct case when count_click_purchase_events>0 then b.session_id end) as qty_click_purchase,



    sum(coalesce(count_screen_views,0) + coalesce(count_page_views,0)) as cnt_pagescreen_views,
    null as pdp_impressions,
    null as pdp_impressions_campaign, 
    null as pdp_impressions_category, 
    null as pdp_impressions_search, 
    null as pdp_impressions_design ,

    count(distinct a.session_id_adj) as cnt_sessions,

    count(distinct case when with_homeonly then b.session_id end) as qty_homeonly,
    null as qty_homefeedclick, 

    sum(count_productclicks_stories) as cnt_productclick_campaigns,
    sum(count_productclicks_designer) as cnt_productclick_designers,
    sum(count_productclicks_search) as cnt_productclick_search,
    sum(count_productclicks_category) as cnt_productclick_category,

    count(distinct case when count_add_favourite_designer_events>0 then b.session_id end) as qty_add_favourite_designer, 
    count(distinct case when count_remove_favourite_designer_events>0 then b.session_id end) as qty_remove_favourite_designer

    FROM {{ ref('dim_ga_sessions') }} a 
    inner join {{ ref('fct_ga_sessions') }} b
    on a.event_date = b.event_date
    and a.session_id = b.session_id
    and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    and b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    left join
    new_account c
    on a.user_id = c.ga_customer_id
    group by 1,2,3,4