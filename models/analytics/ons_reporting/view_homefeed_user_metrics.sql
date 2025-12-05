{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","home","level6","once", "many"],
    )
}}



-- setup date variables
{% if is_incremental() %}
    {% set start_date = var("start_dt_2") %}
{% else %}
    {% set start_date = "'2024-09-01'" %}
{% endif %}

{% set end_date = var("end_dt_1") %}




--# Three different aggregation layers; position, element and entire feed

with position_aggr as (
select event_date,
        user_id,
        user_club, 
        application_country, 
        application_environment, 
        device_category,
        user_days_since_registration,
        cohort_timestamp_utc,
        is_activated_account,
        customer_activation_timestamp_utc,
        customer_marketing_channel,
        customer_registration_initiation_timestamp_utc,
        'position' as level, 
        case 
        when lower(creative_name) like '%herocampaignssub%' then 'HeroCampaignsSub'
        when lower(creative_name) like '%promotioncampaignssub%' then 'PromotionCampaignsSub'
        when lower(creative_name) like '%seasonaldiscountscampaignssub%' then 'SeasonalDiscountsCampaignsSub'
        when lower(creative_name) like '%designercampaignssub%' then 'DesignerCampaignsSub'
        when lower(creative_name) like '%topsellercampaignssub%' then 'TopsellerCampaignsSub'
        when lower(creative_name) like '%inspocampaignssub%' then 'InspoCampaignsSub'
        when lower(creative_name) like '%pricedropcampaignssub%' or lower(creative_name) like '%pricedropscampaignssub%' then 'PriceDropCampaignsSub'
        when lower(creative_name) like '%newcampaignssub%' then 'NewCampaignsSub'
        when lower(creative_name) like '%categorycampaignssub%' then 'CategoryCampaignsSub'
        when lower(creative_name) like '%luxurycampaign%' then 'LuxuryCampaigns'
        when lower(creative_name) like '%herocampaign%' then 'HeroCampaigns'
        when lower(creative_name) like '%promotioncampaign%' then 'PromotionCampaigns'
        when lower(creative_name) like '%seasonaldiscountscampaign%' then 'SeasonalDiscountsCampaigns'
        when lower(creative_name) like '%designercampaign%' then 'DesignerCampaigns'
        when lower(creative_name) like '%topsellercampaign%' then 'TopsellerCampaigns'
        when lower(creative_name) like '%inspocampaign%' then 'InspoCampaigns'
        when lower(creative_name) like '%pricedropcampaign%' or lower(creative_name) like '%pricedropscampaign%' then 'PriceDropCampaigns'
        when lower(creative_name) like '%newcampaign%' then 'NewCampaigns'
        when lower(creative_name) like '%categorycampaign%' then 'CategoryCampaigns'
        when lower(creative_name) like '%toppickscampaign%' then 'TopPicksCampaigns'
        when lower(creative_name) like '%designericon%' then 'DesignerQuickLinks'
        when lower(creative_name) like '%categoryicon%' then 'CategoryIcons'
        when lower(creative_name) in ('webshophomepagebanner','appimagebanner') then 'HomepageBanner'
        when lower(creative_name) in ('diamond article seeall','diamond article slider') then 'DiamondArticleSlider'
        when lower(creative_name) like '%/topseller/%'  or lower(creative_name) = 'topsellerseeall' then 'TopsellerProductSlider'
        when lower(creative_name) like '%continue browsing%'  or lower(creative_name) = 'continuebrowsingseeall' then 'ContinueBrowsingSlider'
        when lower(creative_name) like 'favouritedesignerseeall' or lower(creative_name) like 'favourite designer new in' then 'FavoriteDesignerSlider - NewIn'
        when lower(creative_name) like 'wl low stock' or lower(creative_name) like 'wl price drop' or lower(creative_name) like 'wl promotion' then 'Wishlist - Hot Article'
        when lower(creative_name) like '%campaign%' or lower(promotion_id) like 'campaign_%' then 'Campaigns'
        else creative_name 
        end as homefeed_element,
        is_feed_element,
        creative_name, 
        promotion_id,
        location_id,

        count(distinct case when campaign_viewed >0 then session_id end) as sessions_viewed,
        count(distinct case when campaign_clicked >0 then session_id end) as sessions_clicked,
        -- for the a2c, a2w and transaction, we say that there has to be a campaign click in advance
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0) 
                            or (creative_name in ('wl low stock', 'wl price drop') and campaign_viewed >0 and campaignproduct_with_addtocart >0)
                            then session_id end) as sessions_addtocart,
        count(distinct case when campaign_clicked >0 and campaignproduct_with_addtowishlist >0 then session_id end) as sessions_addtowishlist,
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            or (creative_name in ('wl low stock', 'wl price drop') and campaign_viewed >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            then session_id end) as sessions_transactions,

        sum(campaignproduct_total_addtocart) as campaignproduct_total_addtocart, 
        sum(campaignproduct_total_withtransaction) as campaignproduct_total_withtransaction,

        count(distinct case when campaign_viewed >0 and campaign_clicked >0 and campaignproduct_with_productclick >0 then session_id end) as sessions_product_clicked,
        sum(campaignproduct_total_productclicks) as campaignproduct_total_productclicks

from {{ ref('fct_homefeed_attribution_sessionlevel') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18
)


,element_aggr as (
select event_date,
        user_id,
        user_club, 
        application_country, 
        application_environment, 
        device_category,
        user_days_since_registration,
        cohort_timestamp_utc,
        is_activated_account,
        customer_activation_timestamp_utc,
        customer_marketing_channel,
        customer_registration_initiation_timestamp_utc,
        'element' as level, 
        case 
        when lower(creative_name) like '%herocampaignssub%' then 'HeroCampaignsSub'
        when lower(creative_name) like '%promotioncampaignssub%' then 'PromotionCampaignsSub'
        when lower(creative_name) like '%seasonaldiscountscampaignssub%' then 'SeasonalDiscountsCampaignsSub'
        when lower(creative_name) like '%designercampaignssub%' then 'DesignerCampaignsSub'
        when lower(creative_name) like '%topsellercampaignssub%' then 'TopsellerCampaignsSub'
        when lower(creative_name) like '%inspocampaignssub%' then 'InspoCampaignsSub'
        when lower(creative_name) like '%pricedropcampaignssub%' or lower(creative_name) like '%pricedropscampaignssub%' then 'PriceDropCampaignsSub'
        when lower(creative_name) like '%newcampaignssub%' then 'NewCampaignsSub'
        when lower(creative_name) like '%categorycampaignssub%' then 'CategoryCampaignsSub'
        when lower(creative_name) like '%luxurycampaign%' then 'LuxuryCampaigns'
        when lower(creative_name) like '%herocampaign%' then 'HeroCampaigns'
        when lower(creative_name) like '%promotioncampaign%' then 'PromotionCampaigns'
        when lower(creative_name) like '%seasonaldiscountscampaign%' then 'SeasonalDiscountsCampaigns'
        when lower(creative_name) like '%designercampaign%' then 'DesignerCampaigns'
        when lower(creative_name) like '%topsellercampaign%' then 'TopsellerCampaigns'
        when lower(creative_name) like '%inspocampaign%' then 'InspoCampaigns'
        when lower(creative_name) like '%pricedropcampaign%' or lower(creative_name) like '%pricedropscampaign%' then 'PriceDropCampaigns'
        when lower(creative_name) like '%newcampaign%' then 'NewCampaigns'
        when lower(creative_name) like '%categorycampaign%' then 'CategoryCampaigns'
        when lower(creative_name) like '%toppickscampaign%' then 'TopPicksCampaigns'
        when lower(creative_name) like '%designericon%' then 'DesignerQuickLinks'
        when lower(creative_name) like '%categoryicon%' then 'CategoryIcons'
        when lower(creative_name) in ('webshophomepagebanner','appimagebanner') then 'HomepageBanner'
        when lower(creative_name) in ('diamond article seeall','diamond article slider') then 'DiamondArticleSlider'
        when lower(creative_name) like '%/topseller/%'  or lower(creative_name) = 'topsellerseeall' then 'TopsellerProductSlider'
        when lower(creative_name) like '%continue browsing%'  or lower(creative_name) = 'continuebrowsingseeall' then 'ContinueBrowsingSlider'
        when lower(creative_name) like 'favouritedesignerseeall' or lower(creative_name) like 'favourite%designer%new%in' then 'FavoriteDesignerSlider - NewIn'
        when lower(creative_name) like 'wl low stock' or lower(creative_name) like 'wl price drop' or lower(creative_name) like 'wl promotion' then 'Wishlist - Hot Article'
        when lower(creative_name) like '%campaign%' or lower(promotion_id) like 'campaign_%' then 'Campaigns'
        else creative_name 
        end as homefeed_element,
        is_feed_element,
        '' creative_name, 
        '' promotion_id,
        '' location_id,


        count(distinct case when campaign_viewed >0 then session_id end) as sessions_viewed,
        count(distinct case when campaign_clicked >0 then session_id end) as sessions_clicked,
        -- for the a2c, a2w and transaction, we say that there has to be a campaign click in advance
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0) 
                            or (creative_name in ('wl low stock', 'wl price drop') and campaign_viewed >0 and campaignproduct_with_addtocart >0)
                            then session_id end) as sessions_addtocart,
        count(distinct case when campaign_clicked >0 and campaignproduct_with_addtowishlist >0 then session_id end) as sessions_addtowishlist,
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            or (creative_name in ('wl low stock', 'wl price drop') and campaign_viewed >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            then session_id end) as sessions_transactions,
        sum(campaignproduct_total_addtocart) as campaignproduct_total_addtocart, 
        sum(campaignproduct_total_withtransaction) as campaignproduct_total_withtransaction,

        count(distinct case when campaign_viewed >0 and campaign_clicked >0 and campaignproduct_with_productclick >0 then session_id end) as sessions_product_clicked,
        sum(campaignproduct_total_productclicks) as campaignproduct_total_productclicks

from {{ ref('fct_homefeed_attribution_sessionlevel') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18
)

,feed_aggr as (
select event_date,
        user_id,
        user_club, 
        application_country, 
        application_environment, 
        device_category,
        user_days_since_registration,
        cohort_timestamp_utc,
        is_activated_account,
        customer_activation_timestamp_utc,
        customer_marketing_channel,
        customer_registration_initiation_timestamp_utc,
        'feed' as level,
        '' as  homefeed_element,
        is_feed_element,
        '' as creative_name, 
        '' as promotion_id,
        '' as location_id,

        count(distinct case when campaign_viewed >0 then session_id end) as sessions_viewed,
        count(distinct case when campaign_clicked >0 then session_id end) as sessions_clicked,
        -- for the a2c, a2w and transaction, we say that there has to be a campaign click in advance
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0) 
                            or (creative_name in ('wl low stock', 'wl price drop', 'wl promotion') and campaign_viewed >0 and campaignproduct_with_addtocart >0)
                            then session_id end) as sessions_addtocart,
        count(distinct case when campaign_clicked >0 and campaignproduct_with_addtowishlist >0 then session_id end) as sessions_addtowishlist,
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            or (creative_name in ('wl low stock', 'wl price drop', 'wl promotion') and campaign_viewed >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            then session_id end) as sessions_transactions,
        sum(campaignproduct_total_addtocart) as campaignproduct_total_addtocart, 
        sum(campaignproduct_total_withtransaction) as campaignproduct_total_withtransaction,
        count(distinct case when campaign_viewed >0 and campaign_clicked >0 and campaignproduct_with_productclick >0 then session_id end) as sessions_product_clicked,
        sum(campaignproduct_total_productclicks) as campaignproduct_total_productclicks

from {{ ref('fct_homefeed_attribution_sessionlevel') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and is_feed_element
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18
)
,subsection_aggr as (
select event_date,
        user_id,
        user_club, 
        application_country, 
        application_environment, 
        device_category,
        user_days_since_registration,
        cohort_timestamp_utc,
        is_activated_account,
        customer_activation_timestamp_utc,
        customer_marketing_channel,
        customer_registration_initiation_timestamp_utc,
        'sub section' as level,
        '' as  homefeed_element,
        is_feed_element,
        '' as creative_name, 
        '' as promotion_id,
        '' as location_id,

        count(distinct case when campaign_viewed >0 then session_id end) as sessions_viewed,
        count(distinct case when campaign_clicked >0 then session_id end) as sessions_clicked,
        -- for the a2c, a2w and transaction, we say that there has to be a campaign click in advance
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0) 
                            or (creative_name in ('wl low stock', 'wl price drop' , 'wl promotion') and campaign_viewed >0 and campaignproduct_with_addtocart >0)
                            then session_id end) as sessions_addtocart,
        count(distinct case when campaign_clicked >0 and campaignproduct_with_addtowishlist >0 then session_id end) as sessions_addtowishlist,
        count(distinct case when (campaign_clicked >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            or (creative_name in ('wl low stock', 'wl price drop' , 'wl promotion') and campaign_viewed >0 and campaignproduct_with_addtocart >0 and campaignproduct_withtransaction >0) 
                            then session_id end) as sessions_transactions,
        sum(campaignproduct_total_addtocart) as campaignproduct_total_addtocart, 
        sum(campaignproduct_total_withtransaction) as campaignproduct_total_withtransaction,
        count(distinct case when campaign_viewed >0 and campaign_clicked >0 and campaignproduct_with_productclick >0 then session_id end) as sessions_product_clicked,
        sum(campaignproduct_total_productclicks) as campaignproduct_total_productclicks

from {{ ref('fct_homefeed_attribution_sessionlevel') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and creative_name like '%campaignssub%'
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18
)

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
* from position_Aggr 
union distinct 
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
* from element_aggr
union distinct 
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
* from feed_aggr
union distinct 
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
* from subsection_aggr