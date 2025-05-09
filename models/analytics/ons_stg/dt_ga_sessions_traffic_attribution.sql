{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level6","once","many"],
    )
}}


with base as (
select distinct 
       event_date
     , session_id
     , user_id
     --
     , first_value(event_traffic_source_attributed)   over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_source_attributed
     , first_value(event_traffic_campaign_attributed) over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_campaign_attributed
     , first_value(event_traffic_medium_attributed)   over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_medium_attributed
     --
     , first_value(event_traffic_source_attributed_w_excl)   over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_source_attributed_w_excl
     , first_value(event_traffic_campaign_attributed_w_excl) over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_campaign_attributed_w_excl
     , first_value(event_traffic_medium_attributed_w_excl)   over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_medium_attributed_w_excl
     --
from {{ ref('dt_ga_attribution_events_final') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
and (days_since_previous_nondirect <=6 or days_since_previous_nondirect_or_excl <=6) -- we only use nondirect attributions if the last previous was up to 6 days before 
and user_id is not null
and session_id is not null
)


select event_date
     , session_id
     , user_id
     , traffic_source_attributed
     , traffic_campaign_attributed
     , traffic_medium_attributed
     , traffic_source_attributed_w_excl
     , traffic_campaign_attributed_w_excl
     , traffic_medium_attributed_w_excl
     --
     , case when (traffic_source_attributed = '(direct)' and traffic_medium_attributed = '(not set)') or
                 traffic_medium_attributed = '(none)' or
                 traffic_medium_attributed = 'direct' or 
                 traffic_medium_attributed = 'organic'
            then 'Direct & Organic'
            when traffic_medium_attributed in ('email', 'e-mail', 'e_main', 'e mail') or traffic_source_attributed in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
            when traffic_medium_attributed = 'push-notification' or traffic_medium_attributed = 'in-app-message'  then 'Push & In-APP notification'
            when regexp_like(traffic_source_attributed, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') and  regexp_like(traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
            when traffic_medium_attributed = 'global_social' then 'Paid social'
            when traffic_medium_attributed = 'global_display' then 'Retargeting'
            when traffic_medium_attributed = 'pdp_share' or traffic_source_attributed = 'invitation' then 'Viral'
            when regexp_like(traffic_medium_attributed, '^(affiliate|affiliatesl)$') then 'Affiliates'
            when traffic_medium_attributed = 'referral' then 'Referral'
            when regexp_like(traffic_source_attributed, '^(google|bing)$') and regexp_like(traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
       end as channel_grouping_attributed
     --
     , case when (traffic_source_attributed_w_excl = '(direct)' and traffic_medium_attributed_w_excl = '(not set)') or
                 traffic_medium_attributed_w_excl = '(none)' or
                 traffic_medium_attributed_w_excl = 'direct' or
                 traffic_medium_attributed_w_excl = 'organic'
            then 'Direct & Organic'
            when traffic_medium_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail') OR traffic_source_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
            when traffic_medium_attributed_w_excl = 'push-notification' or traffic_medium_attributed_w_excl = 'in-app-message' then 'Push & In-APP notification'
            when regexp_like(traffic_source_attributed_w_excl, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') AND regexp_like(traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
            when traffic_medium_attributed_w_excl = 'global_social' then 'Paid social'
            when traffic_medium_attributed_w_excl = 'global_display' then 'Retargeting'
            when traffic_medium_attributed_w_excl = 'pdp_share' or traffic_source_attributed_w_excl = 'invitation' then 'Viral'
            when regexp_like(traffic_medium_attributed_w_excl, '^(affiliate|affiliatesl)$') then 'Affiliates'
            when traffic_medium_attributed_w_excl = 'referral' then 'Referral'
            when regexp_like(traffic_source_attributed_w_excl, '^(google|bing)$') and regexp_like(traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
       end as channel_grouping_attributed_w_excl
      --
from base