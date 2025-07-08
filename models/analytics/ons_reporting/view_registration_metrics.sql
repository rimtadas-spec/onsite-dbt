
{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","once"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

with fct_ga_sessions as (
    select * from {{ ref('fct_ga_sessions') }}
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)
, dim_ga_sessions as (
    select * from {{ ref('dim_ga_sessions') }}
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)
, registration_metrics as (
select a.event_date
     , device_category
     , geo_country as country
     , geo_region as region
     , geo_city as city
     --get the below 2 dimensions correctly later when needed, for now kept null as placeholder
     , cast(null as varchar) as invite_code_landingpage --regexp_extract(session_landing_page, 'rc=([^?&#]*)', 1) as invite_code_landingpage
     , cast(null as int) as code_prefilled--coalesce(length(regexp_extract(session_landing_page, 'rc=([^?&#]*)', 1)), 0) >= 3 as code_prefilled
     , coalesce(coalesce(registration_traffic_source, first_traffic_source), last_traffic_source) as traffic_source
     , coalesce(coalesce(registration_traffic_medium, first_traffic_medium), last_traffic_medium) as traffic_medium
     , coalesce(coalesce(registration_traffic_campaign, first_traffic_campaign), last_traffic_campaign) as traffic_campaign
     , coalesce(coalesce(registration_traffic_content, first_traffic_content), last_traffic_content) as traffic_content
   
     , count(distinct case when count_registration_started_events>0 then a.session_id end) as session_registration_started
     , count(distinct case when count_registration_success_events>0 then a.session_id end)  as sessions_registration_success
     , count(distinct case when count_registration_forbidden_referrer_events>0 then a.session_id end)  as sessions_forbidden_referrer

     , count(distinct case when registration_error_events like '%error_registration_account_active%' then a.session_id end)  as sessions_error_account_active
     , count(distinct case when registration_error_events like '%error_registration_account_pending%' then a.session_id end)  as sessions_error_account_pending
     , count(distinct case when registration_error_events like '%error_registration_timestamp_missing%' then a.session_id end)  as sessions_error_timestamp_missing
     , count(distinct case when registration_error_events like '%error_registration_code_expired%' then a.session_id end)  as sessions_error_code_expired
     , count(distinct case when registration_error_events like '%error_registration_code_no_balance%' then a.session_id end)  as sessions_error_code_no_balance
     , count(distinct case when registration_error_events like '%error_registration_code_invalid%' then a.session_id end)  as sessions_error_code_invalid
     , count(distinct case when registration_error_events like '%timestamp_missing%' or 
                                registration_error_events like '%code_expired%' or 
                                registration_error_events like '%code_no_balance%' or 
                                registration_error_events like '%code_invalid%'                             
                      then  a.session_id end)  as sessions_error_any_type    

from fct_ga_sessions  a 
left join dim_ga_sessions b
on a.event_date = b.event_date
and a.session_id = b.session_id
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11
)
select 
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, *
, case when traffic_source = 'fb_g' then 'Paid Social'
              when traffic_source='invitation' then 'Invitation'
              when traffic_medium = 'organic' then 'organic search'
    when traffic_medium = 'referral' then 'other referral'
    else 'other' end as acqusition_channel_grouped
, CASE
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('aff', 'an', 'gan', 'other', 'partner', 'partner_g', 'adv', 'banner', 'affiliate') THEN 'affiliate'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('combi',
        'comp',
        'company_application') THEN 'b2b'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'comp_%' THEN 'comp_bpm'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('disp',
        'hpto') THEN 'display'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('dbm') THEN 'doubleclick'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('event') THEN 'event'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'fb%' THEN 'facebook'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('infl',
        'infl_g') THEN 'influencer'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('insta', 'insta_p') THEN 'instagram'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) IN ('linkedin',
        'linkedin_p',
        'xing') THEN 'linkedin'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'nl%' THEN 'newsletter'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'parcel%' THEN 'parcelinserts'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'gmail' THEN 'gmail_ads'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'gplus' THEN 'google plus'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'pin' THEN 'pinterest'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'podcast' THEN 'podcast'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'pr' THEN 'pr'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'print_%' THEN 'print'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'post_%' THEN 'print'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'schubo%' THEN 'schubo'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) LIKE 'twitr%' THEN 'twitter'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'search' THEN 'search'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'snpcht' THEN 'snapchat'
        WHEN traffic_source='invitation' THEN 'viral'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'youtube' THEN 'youtube'
        WHEN LOWER(CAST(SPLIT_PART(traffic_campaign, ':', 3) AS VARCHAR)) = 'tik' THEN 'tiktok'
    ELSE
    'other'
    END as traffic_acqusition_mapped
from 
registration_metrics