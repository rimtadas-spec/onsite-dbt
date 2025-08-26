{{
    config(
    materialized='table',
    unique_key='fcms_id',
    tags=["starburst","level5","once","datamart"],
    )
}}



with base1 as (
select lower(trim(event_traffic_source)) as event_traffic_source
     , lower(event_traffic_medium) as event_traffic_medium
     , lower(trim(event_traffic_campaign)) as event_traffic_campaign
from {{ ref('dt_attribution_events_clean') }}
group by 1,2,3
)


, base2 as (
select
    *,
    case 
        when event_traffic_source = 'direct' and event_traffic_medium = 'direct' and event_traffic_campaign = 'direct' then 'Direct'
        when event_traffic_medium in ('email', 'push-notification','in-app-message') then 'CRM Activities'
        when event_traffic_medium = 'referral' then 'Referral'
        when event_traffic_medium in ('organic','cpc') then 'Organic Search'
        when regexp_like(event_traffic_campaign, '(:insta:|:fborg:|:fb_g:|:tik:|:snpcht:|:pin:|:youtube:|:disp_rtbhouse:|:rtbhouse:|:disp_criteo:|:criteo)') then 'Paid Activities'
        when event_traffic_medium in ('pricetag','pdp_share') or event_traffic_source like '%invitat%' or event_traffic_campaign like '%invitat%' then 'Member Sharing'
        when event_traffic_medium in ('link','account','registration') then 'Unsubscribes'
        else 'Others'
    end as traffic_origin,
    case
        when event_traffic_medium in ('email', 'push-notification','in-app-message')  and (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) then upper(regexp_extract(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}'))
        when event_traffic_medium in ('email', 'push-notification','in-app-message')  and event_traffic_source in ('journey','newsletter-daily','newsletter-bi-weekly') then upper(regexp_extract(lower(event_traffic_campaign),'b[jtan]s*[0-9]{1,}'))
        else null
    end as campaign_id
from base1
)


, base3 as (
select 
b2.*, 
case 
    when event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}') then split_part(event_traffic_campaign, ':', 4)
    when event_traffic_source in ('journey','newsletter-daily','newsletter-bi-weekly') then j.campaign_name
    else null
end as campaign_name,
case       
    when  (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) and split_part(event_traffic_campaign, ':', 5) = 'cc_ass' then 'assortment'
    when  (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) and split_part(event_traffic_campaign, ':', 5) = 'cc_pro' then 'promotion'
    when  (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) and split_part(event_traffic_campaign, ':', 5) = 'cc_beh' then 'behavioral'
    when  (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) and split_part(event_traffic_campaign, ':', 5) = 'cc_acc' then 'account'
    when  (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) and split_part(event_traffic_campaign, ':', 5) = 'cc_vir' then 'viral'
    when event_traffic_source = 'email-bestsecret-logo' then 'email logo'
    when  event_traffic_source in ('journey','newsletter-daily','newsletter-bi-weekly') then j.campaign_content
    when traffic_origin = 'Direct' then 'direct'
    else null
end as traffic_content,
case     
    when  (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) then 'special campaign'
    when  event_traffic_source in ('journey','newsletter-daily','newsletter-bi-weekly') then j.campaign_type_detailed
    when traffic_origin = 'Direct' then 'direct'
    else null
end as traffic_type_detailed,
case        
    when traffic_origin = 'Direct' then 'direct'
    when  (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) then 'special campaign'
    when  event_traffic_source in ('journey','newsletter-daily','newsletter-bi-weekly') then j.campaign_type
    when  event_traffic_campaign not like '%retargeting%' and regexp_like(event_traffic_campaign, '(:fborg:|:fb_g:|:insta:)') then 'meta acquisition'
    when  event_traffic_campaign like '%retargeting%' and regexp_like(event_traffic_campaign, '(:fborg:|:fb_g:|:insta:)') then 'meta retargeting'
    when  event_traffic_campaign not like '%retargeting%' and regexp_like(event_traffic_campaign, '(:tik:)') then 'tiktok acquisition'
    when  event_traffic_campaign like '%retargeting%' and regexp_like(event_traffic_campaign, '(:tik:)') then 'tiktok retargeting'
    when  regexp_like(event_traffic_campaign, '(:snpcht:)') then 'snapchat acquisition'
    when  regexp_like(event_traffic_campaign, '(:pin:)') then 'pinterest aquisition'
    when  regexp_like(event_traffic_campaign, '(:youtube:)') then 'youtube acquisition'
    when  regexp_like(event_traffic_campaign, '(:disp_rtbhouse:|:rtbhouse:)') then 'rtbh retargeting'
    when  regexp_like(event_traffic_campaign, '(:disp_criteo:|:criteo)') then 'criteo retargeting'
    else null
end as traffic_type,
case 
    when traffic_origin = 'CRM Activities' and event_traffic_medium in ('email','in-app-message','push-notification') then event_traffic_medium
    when regexp_like(event_traffic_campaign, '(:fborg:|:fb_g:|:insta:)') then 'meta'
    when regexp_like(event_traffic_campaign, '(:tik:)') then 'tiktok'
    when regexp_like(event_traffic_campaign, '(:snpcht:)') then 'snapchat'
    when regexp_like(event_traffic_campaign, '(:pin:)') then 'pinterest'
    when regexp_like(event_traffic_campaign, '(:youtube:)') then 'youtube'
    when regexp_like(event_traffic_campaign, '(:disp_rtbhouse:|:rtbhouse:)') then 'rtbh'
    when regexp_like(event_traffic_campaign, '(:disp_criteo:|:criteo)') then 'criteo'
    when event_traffic_medium = 'pricetag' then 'pricetag'
    when event_traffic_medium = 'pdp_share' then 'product share' 
    when event_traffic_source like '%invitat%' or event_traffic_campaign like '%invitat%' then 'invitation'
    when event_traffic_medium = 'link' then 'email unsubscribe'
    when event_traffic_medium = 'account' then 'webshop unsubscribe'
    when event_traffic_medium = 'registration' then 'registration unsubscribe'
    when traffic_origin in ('Direct','Organic Search','Others') then event_traffic_source
    else null 
end as traffic_canal,
case     
    when (event_traffic_source = 'special-campaign' or regexp_like(lower(event_traffic_campaign),'ems*-s*[0-9]{1,}')) then 'engagement'
    when event_traffic_source = 'email-bestsecret-logo' then 'transactional'
    when  event_traffic_source in ('journey','newsletter-daily','newsletter-bi-weekly') then j.campaign_character
    when traffic_origin = 'Paid Activities' and event_traffic_campaign not like '%retargeting%' then 'paid acquisition'
    when traffic_origin = 'Paid Activities' and event_traffic_campaign like '%retargeting%' then 'paid retargeting'
    when event_traffic_medium = 'pricetag' then 'pricetag'
    when event_traffic_medium = 'pdp_share' then 'product share' 
    when event_traffic_source like '%invitat%' or event_traffic_campaign like '%invitat%' then 'invitation'
    when event_traffic_medium = 'link' then 'email unsubscribe'
    when event_traffic_medium = 'account' then 'webshop unsubscribe'
    when event_traffic_medium like '%registration%' then 'registration unsubscribe'
    when traffic_origin = 'Direct' then 'direct'
    when traffic_origin = 'Organic Search' and event_traffic_source in ('google','bing','ecosia.org','duckduckgo','yahoo') then event_traffic_source
    when traffic_origin = 'Organic Search' and event_traffic_source not in ('google','bing','ecosia.org','duckduckgo','yahoo') then 'organic search (others)'
    else null
end as traffic_character
from base2 as b2
left join 
     {{ source('dmd_mrt_marketing', 'dim_journeys') }} as j
on b2.campaign_id = j.campaign_id
)


, base4 as (
select *, 
       case
        when traffic_origin = 'Direct' then 'Direct'
        when traffic_origin = 'CRM Activities' and traffic_content = 'assortment' then 'CRM Assortment'
        when traffic_origin = 'CRM Activities' and traffic_content = 'promotion' then 'CRM Promotion'
        when traffic_origin = 'CRM Activities' and traffic_content = 'behavioral' then 'CRM Behavioral'
        when traffic_origin = 'CRM Activities' and traffic_content = 'account' then 'CRM Account'
        when traffic_origin = 'CRM Activities' and traffic_content = 'viral' then 'CRM Viral'
        when traffic_origin = 'CRM Activities' and traffic_content = 'email logo' then 'CRM Email Logo'
        when traffic_origin = 'CRM Activities' then 'CRM Unclassified'
        when traffic_character = 'paid aquisition' then 'Paid Acquisition'
        when traffic_character = 'paid retargeting' then 'Paid Retargeting'
        else traffic_origin
       end as traffic_origin_detailed
from base3
)


, base5 as (
select 
    traffic_origin,
    cast((case when traffic_origin = 'Direct' then 1
               when traffic_origin = 'CRM Activities' then 2
               when traffic_origin = 'Paid Activities' then 3
               when traffic_origin = 'Organic Search' then 4
               when traffic_origin = 'Member Sharing' then 5
               when traffic_origin = 'Referral' then 6
               when traffic_origin = 'Unsubscribes' then 7
               when traffic_origin = 'Others' then 8
          end)
        as bigint) as traffic_origin_index,
    traffic_origin_detailed,
    cast((case when traffic_origin_detailed = 'Direct' then 1
               when traffic_origin_detailed = 'CRM Assortment' then 2
               when traffic_origin_detailed = 'CRM Behavioral' then 3
               when traffic_origin_detailed = 'CRM Promotion' then 4
               when traffic_origin_detailed = 'CRM Account' then 5
               when traffic_origin_detailed = 'CRM Viral' then 6
               when traffic_origin_detailed = 'CRM Email Logo' then 7
               when traffic_origin_detailed = 'CRM Unclassified' then 8
               when traffic_origin_detailed = 'Paid Acquisition' then 9
               when traffic_origin_detailed = 'Paid Retargeting' then 10
               else 11
          end)
        as bigint) as traffic_origin_detailed_index,
    traffic_character,
    cast((case when traffic_character = 'direct' then 1
               when traffic_character = 'engagement' then 2
               when traffic_character = 'transactional' then 3
               when traffic_character = 'survey' then 4
               when traffic_character = 'paid acquisition' then 5
               when traffic_character = 'paid retargeting' then 6
               when traffic_character = 'pricetag' then 7
               when traffic_character = 'product share' then 8
               when traffic_character = 'invitation' then 9
               when traffic_character = 'email unsubscribe' then 10
               when traffic_character = 'webshop unsubscribe' then 11
               when traffic_character = 'registration unsubscribe' then 12
               when traffic_character = 'google' then 13
               when traffic_character = 'bing' then 14
               when traffic_character = 'ecosia.org' then 15
               when traffic_character = 'duckduckgo' then 16
               when traffic_character = 'yahoo' then 17
               when traffic_character = 'organic search (others)' then 17
               else 13
           end)
        as bigint) as traffic_character_index,
    traffic_canal,
    cast((case when traffic_canal = 'direct' then 1
               when traffic_canal = 'email' then 2
               when traffic_canal = 'push-notification' then 3
               when traffic_canal = 'in-app-message' then 4
               when traffic_canal = 'meta' then 5
               when traffic_canal = 'tiktok' then 6
               when traffic_canal = 'youtube' then 7
               when traffic_canal = 'snapchat' then 8
               when traffic_canal = 'pinterest' then 9
               when traffic_canal = 'rtbh' then 10
               when traffic_canal = 'criteo' then 11
               when traffic_canal = 'pricetag' then 12
               when traffic_canal = 'product share'  then 13
               when traffic_canal = 'invitation' then 14
               when traffic_canal = 'email unsubscribe' then 15
               when traffic_canal = 'webshop unsubscribe' then 16
               when traffic_canal = 'registration unsubscribe' then 17
               else 18
          end)
        as bigint) as traffic_canal_index,
    traffic_type,
    cast((case when traffic_type = 'direct' then 0 
               when traffic_type = 'daily newsletter' then 1
               when traffic_type = 'bi-weekly newsletter' then 2
               when traffic_type = 'special campaign' then 3
               when traffic_type = 'engagement journey' then 4
               when traffic_type = 'transactional journey' then 5
               when traffic_type = 'survey journey' then 6
               when traffic_type = 'transactional system' then 7
               when traffic_type = 'meta acquisition' then 8
               when traffic_type = 'tiktok acquisition' then 9
               when traffic_type = 'youtube acquisition' then 10
               when traffic_type = 'snapchat acquisition' then 11
               when traffic_type = 'pinterest acquisition' then 12
               when traffic_type = 'rtbh retargeting' then 13
               when traffic_type = 'criteo retargeting' then 14
               when traffic_type = 'meta retargeting' then 15
               else 16
          end)
        as bigint) as traffic_type_index,
    traffic_type_detailed,
    cast((case when traffic_type_detailed = 'direct' then 1 
               when traffic_type_detailed = 'daily newsletter' then 2
               when traffic_type_detailed = 'bi-weekly newsletter' then 3
               when traffic_type_detailed = 'special campaign' then 4
               when traffic_type_detailed = 'behavioral journey' then 5
               when traffic_type_detailed = 'purchase journey' then 6
               when traffic_type_detailed = 'registration journey' then 7
               when traffic_type_detailed = 'account journey' then 8
               when traffic_type_detailed = 'promotional journey' then 9
               when traffic_type_detailed = 'csat survey' then 10
               when traffic_type_detailed = 'sifting journey' then 11
               when traffic_type_detailed = 'viralfraud' then 12
               else 13
          end)
        as bigint) as traffic_type_detailed_index,
    traffic_content,
    cast((case when traffic_content = 'direct' then 1 
               when traffic_content = 'assortment' then 2
               when traffic_content = 'bihavioral' then 3
               when traffic_content = 'promotional' then 4
               when traffic_content = 'purchase' then 5
               when traffic_content = 'registration' then 6
               when traffic_content = 'account' then 7
               when traffic_content = 'viral' then 8
               when traffic_content = 'survey' then 9
               when traffic_content = 'sifting' then 10
               when traffic_content = 'system' then 11
               when traffic_content = 'email logo' then 12
               else 13
          end)
        as bigint) as traffic_content_index,
    campaign_id,
    campaign_name,
    event_traffic_source as traffic_source,
    event_traffic_medium as traffic_medium,
    event_traffic_campaign as traffic_campaign
from base4
)

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , trim(concat(coalesce(lower(trim(traffic_source)),''),'-',coalesce(lower(traffic_medium),''),'-',coalesce(lower(traffic_campaign),'') )) as fcms_id
     , *
from base5