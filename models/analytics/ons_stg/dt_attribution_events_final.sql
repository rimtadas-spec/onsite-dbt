{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level4","once"], 
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %} -- the earliest, this can be set to the min event_date from dt_attribution_events_clean + 7 days
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

{% set start_date = "'2025-05-01'" %}
{% set end_date = "'2025-06-03'" %}

     -- for attribution processing
{% set start_date_attr = "date_add('day', " ~ -7 ~ ", date(" ~ start_date ~ ") )" %}



-- Get excluded journeys
with excluded_journeys as (
select array_join( array_agg( lower(campaign_id) order by campaign_id), '|') as excluded_journeys_list
from {{ source('dmd_mrt_marketing', 'dim_journeys') }}
where exclude_from_revenue_attribution = true
)


-- Here we set flags if a session is direct (is_direct) or direct including exclusion campaigns (is_direct_or_exclusion_source)
-- Thereafter, we create a column with the event_timestamps for the non-direct sources. (this will be needed in the next step). 
-- If the session is direct, this field will give null 
, attr1 as (
select *
     , case when not is_direct then event_timestamp_utc end as event_timestamp_utc_nondirect
     , case when not is_direct_or_exclusion_source then event_timestamp_utc end as event_timestamp_utc_nondirect_or_exclusion 
from (
      select coalesce(user_id, user_id_sessiondim) as user_id
           , event_date
           , session_id
           , application_environment
           , event_timestamp_utc
           , event_name
           --
           , event_traffic_campaign
           , event_traffic_source
           , event_traffic_medium
           , event_traffic_content
           --
           -- recode traffic dimensions to direct when they are from an exclusion journey
           -- the exclusions can only identified based on the camapign value
           , case when regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) then 'direct' else event_traffic_campaign end as event_traffic_campaign_w_excl
           , case when regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) then 'direct' else event_traffic_source end as event_traffic_source_w_excl
           , case when regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) then 'direct' else event_traffic_medium end as event_traffic_medium_w_excl
           , case when regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) then 'direct' else event_traffic_content end as event_traffic_content_w_excl
           --
           , session_landing_page
           -- identify direct sessions
           , event_name = 'direct' as is_direct
           -- identify sessions originating from excluded journeys
           , regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) as is_exclusion_source
           -- identify direct sessions or sessions originating from excluded journeys
           , event_name = 'direct' or regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) as is_direct_or_exclusion_source
           --
           , count_addtocarts
           , count_addtowishlists
           , count_productclicks
      from {{ ref('dt_attribution_events_clean') }}
      where event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )
     )
-- where session_id in (
--           '0F899531B5CD46D7B5D890939B79ABC51747805525'
--         , '746136661.17478077021747807701'
--         , '0F899531B5CD46D7B5D890939B79ABC51747841516'
--         , '0F899531B5CD46D7B5D890939B79ABC51747914185'
--         , '0F899531B5CD46D7B5D890939B79ABC51747924223'
--         , '153022008.17479242261747924225'
--         , '0F899531B5CD46D7B5D890939B79ABC51748026920'
--         , '0F899531B5CD46D7B5D890939B79ABC51748034205'
--         , '0F899531B5CD46D7B5D890939B79ABC51748071241'
--         , '0F899531B5CD46D7B5D890939B79ABC51748717783'
--         , '261672784.17487212661748721265'
--         , '0F899531B5CD46D7B5D890939B79ABC51748726542'
--         , '0F899531B5CD46D7B5D890939B79ABC51748756054'
--         , '0F899531B5CD46D7B5D890939B79ABC51748760251'
--         , '0F899531B5CD46D7B5D890939B79ABC51748764014'
--         , '0F899531B5CD46D7B5D890939B79ABC51748785472'
--         , '0F899531B5CD46D7B5D890939B79ABC51748792387'
--         , '0F899531B5CD46D7B5D890939B79ABC51748846500'
--         , '0F899531B5CD46D7B5D890939B79ABC51748858821'
--         , '0F899531B5CD46D7B5D890939B79ABC51748898992'
--         , '437703632.17488997371748899736'
--       )
-- order by event_timestamp_utc desc
)


-- In this step we look back for the previous nun-null value in the created event_timestamp column  
, attr2 as (
select *
     --
     , case when is_direct then max(previous_nondirect_timestamp_utc_helper) over w2 end as previous_nondirect_timestamp_utc
     -- , case when is_direct then max(previous_nondirect_or_excl_timestamp_utc_helper) over w2 end as previous_nondirect_or_excl_timestamp_utc
     , case when is_direct_or_exclusion_source then max(previous_nondirect_or_excl_timestamp_utc_helper) over w2 end as previous_nondirect_or_excl_timestamp_utc
     --
     , date_diff('day', (case when is_direct then max(previous_nondirect_timestamp_utc_helper) over w2 end), event_timestamp_utc) as days_since_previous_nondirect
     -- , date_diff('day', (case when is_direct then max(previous_nondirect_or_excl_timestamp_utc_helper) over w2 end), event_timestamp_utc) as days_since_previous_nondirect_or_excl
     , date_diff('day', (case when is_direct_or_exclusion_source then max(previous_nondirect_or_excl_timestamp_utc_helper) over w2 end), event_timestamp_utc) as days_since_previous_nondirect_or_excl
from( 
     select *
            -- here we do the lookback for the non-null value 
            -- because trino sql doesn't support ignore nulls, we will first create a helper column and then max it in the next step
          , case when is_direct then last_value(event_timestamp_utc_nondirect) over w1 end as previous_nondirect_timestamp_utc_helper
          , case when is_direct_or_exclusion_source then last_value(event_timestamp_utc_nondirect_or_exclusion) over w1 end as previous_nondirect_or_excl_timestamp_utc_helper
     from attr1
     window w1 as (partition by user_id order by event_timestamp_utc rows between unbounded preceding and 1 preceding) 
    )
window w2 as (partition by user_id order by event_timestamp_utc rows between unbounded preceding and current row)
-- order by event_timestamp_utc desc
)


-- Now we do a selfjoin, join on the last previous nondirect event timestamp 
, attr3 as (
select a.*
     -- MAKE SURE TO CALL THE CORRECT COLUMN WITH THE ALREADY EXCLUDED JOURNEYS
     , b.event_traffic_campaign as event_traffic_campaign_attributed
     , b.event_traffic_source as event_traffic_source_attributed
     , b.event_traffic_medium as event_traffic_medium_attributed
     , b.event_traffic_content as event_traffic_content_attributed
     --
     , c.event_traffic_campaign_w_excl as event_traffic_campaign_attributed_w_excl
     , c.event_traffic_source_w_excl as event_traffic_source_attributed_w_excl
     , c.event_traffic_medium_w_excl as event_traffic_medium_attributed_w_excl
     , c.event_traffic_content_w_excl as event_traffic_content_attributed_w_excl
from attr2 a 
left join attr2 b on a.user_id = b.user_id and a.previous_nondirect_timestamp_utc = b.event_timestamp_utc
left join attr2 c on a.user_id = c.user_id and a.previous_nondirect_or_excl_timestamp_utc = c.event_timestamp_utc
-- order by event_timestamp_utc desc
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , user_id
     , event_date
     , session_id
     , application_environment
     , event_timestamp_utc
     , event_name
     --
     , event_traffic_campaign
     , event_traffic_source
     , event_traffic_medium
     , event_traffic_content
     --
     , event_traffic_campaign_w_excl
     , event_traffic_source_w_excl
     , event_traffic_medium_w_excl
     , event_traffic_content_w_excl
     --
     , count_addtocarts
     , count_addtowishlists
     , count_productclicks
     --
     , session_landing_page
     --
     , is_direct
     , is_exclusion_source
     , is_direct_or_exclusion_source
     --
     , cast(event_timestamp_utc_nondirect as timestamp(6)) as event_timestamp_utc_nondirect
     , cast(event_timestamp_utc_nondirect_or_exclusion as timestamp(6)) as event_timestamp_utc_nondirect_or_exclusion
     , cast(previous_nondirect_timestamp_utc as timestamp(6)) as previous_nondirect_timestamp_utc
     , cast(previous_nondirect_or_excl_timestamp_utc as timestamp(6)) as previous_nondirect_or_excl_timestamp_utc
     --
     , cast(days_since_previous_nondirect as bigint) as days_since_previous_nondirect
     , cast(days_since_previous_nondirect_or_excl as bigint) as days_since_previous_nondirect_or_excl
     --
     , event_traffic_source_attributed
     , event_traffic_campaign_attributed
     , event_traffic_medium_attributed
     , event_traffic_content_attributed
     --
     , event_traffic_campaign_attributed_w_excl
     , event_traffic_source_attributed_w_excl
     , event_traffic_medium_attributed_w_excl
     , event_traffic_content_attributed_w_excl
     --
     , cast(date_diff('hour', previous_nondirect_timestamp_utc, event_timestamp_utc) as bigint) as hours_since_previous_nondirect
     , cast(date_diff('hour', previous_nondirect_or_excl_timestamp_utc, event_timestamp_utc) as bigint) as hours_since_previous_nondirect_or_excl
from attr3 
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
-- and session_id in (
--           '0F899531B5CD46D7B5D890939B79ABC51747805525'
--         , '746136661.17478077021747807701'
--         , '0F899531B5CD46D7B5D890939B79ABC51747841516'
--         , '0F899531B5CD46D7B5D890939B79ABC51747914185'
--         , '0F899531B5CD46D7B5D890939B79ABC51747924223'
--         , '153022008.17479242261747924225'
--         , '0F899531B5CD46D7B5D890939B79ABC51748026920'
--         , '0F899531B5CD46D7B5D890939B79ABC51748034205'
--         , '0F899531B5CD46D7B5D890939B79ABC51748071241'
--         , '0F899531B5CD46D7B5D890939B79ABC51748717783'
--         , '261672784.17487212661748721265'
--         , '0F899531B5CD46D7B5D890939B79ABC51748726542'
--         , '0F899531B5CD46D7B5D890939B79ABC51748756054'
--         , '0F899531B5CD46D7B5D890939B79ABC51748760251'
--         , '0F899531B5CD46D7B5D890939B79ABC51748764014'
--         , '0F899531B5CD46D7B5D890939B79ABC51748785472'
--         , '0F899531B5CD46D7B5D890939B79ABC51748792387'
--         , '0F899531B5CD46D7B5D890939B79ABC51748846500'
--         , '0F899531B5CD46D7B5D890939B79ABC51748858821'
--         , '0F899531B5CD46D7B5D890939B79ABC51748898992'
--         , '437703632.17488997371748899736'
--       )
-- order by event_timestamp_utc desc