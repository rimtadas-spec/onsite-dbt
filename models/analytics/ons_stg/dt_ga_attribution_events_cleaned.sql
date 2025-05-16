{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","once"],
    )
}}



{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}



-- This script extracts all traffic source events and put into on table. If we have sessions without any traffic source, we add them as well (these will be direct)
-- Duplicate traffic sources are also removed in this step 


with base as (
select distinct 
       event_date
     , user_id
     , session_id
     , event_timestamp_utc
     , event_name
     , event_traffic_source
     , event_traffic_campaign
     , event_traffic_medium
     , event_traffic_content
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
-- we take all events where at least one source is non null 
and (
     event_traffic_source   is not null or 
     event_traffic_campaign is not null or 
     event_traffic_medium   is not null or 
     event_traffic_content  is not null
    )
)


-- UNION this together with all sessions that do not have any campaign sources
, attributions0 as (
select * 
from base
--
union all
--
select event_date
     , user_id
     , session_id
     , start_timestamp_utc as event_timestamp_utc
     , 'direct' as event_name
     , 'direct' as event_traffic_source
     , 'direct' as event_traffic_campaign
     , 'direct' as event_traffic_medium
     , 'direct' as event_traffic_content
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and session_id = session_id_adj
and first_traffic_source   is null 
and first_traffic_medium   is null 
and first_traffic_campaign is null
and irst_traffic_content   is null
)

-- There are some duplicates need to be removed. Sometimes in a session we have the same traffic source multiple times within a very short timeframe, and we dont want to count these duplicates. 
-- Let's check the previous traffic source, and also when this happened
,  attributions as (
select *
     , lag(event_traffic_source)   over (partition by user_id order by event_timestamp_utc, event_name asc) as prev_traffic_source
     , lag(event_traffic_campaign) over (partition by user_id order by event_timestamp_utc, event_name asc) as prev_traffic_campaign
     , lag(event_traffic_medium)   over (partition by user_id order by event_timestamp_utc, event_name asc) as prev_traffic_medium
     , lag(event_traffic_content)  over (partition by user_id order by event_timestamp_utc, event_name asc) as prev_traffic_content
	 --
	 , date_diff('second', lag(event_timestamp_utc) over (partition by user_id order by event_timestamp_utc, event_name asc), event_timestamp_utc) as seconds_to_prev
	 --
from attributions0
)

-- get session dimesions data
, dim_ga_sessions as (
select event_date
     , session_id
     , user_id
     , application_environment
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

-- get session fact data
, fct_ga_sessions as (
select event_date
     , session_id
     , session_landing_page
     , count_addtocarts
     , count_addtowishlists
     , count_productclicks
from {{ ref('fct_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- Create flag to check if the event is the same as previous, and within 5 seconds
-- we could probably adjust this up a bit, still to define -> no real rational to use 5 seconds instead of 10 or 30 
-- we also add a few session metrics from sessions fact that will be used in other reportings
-- finally we filter on the created flag
select * 
from ( 
      select b.user_id as user_id_sessiondim
           , b.application_environment
           , a.event_date
           , a.user_id
           , a.session_id
           , a.event_timestamp_utc
           , a.event_name
           --
           , a.event_traffic_source
           , a.event_traffic_campaign
           , a.event_traffic_medium
           , a.event_traffic_content
           --
           , a.prev_traffic_source
           , a.prev_traffic_campaign
           , a.prev_traffic_medium
           , a.prev_traffic_content
           --
           , cast(a.seconds_to_prev as bigint) as seconds_to_prev
           --
           --  here we create the flag 
      	   , a.event_traffic_source   = a.prev_traffic_source   and 
             a.event_traffic_campaign = a.prev_traffic_campaign and
             a.event_traffic_medium   = a.prev_traffic_medium   and
             a.event_traffic_content  = a.prev_traffic_content  and
             a.seconds_to_prev between 0 and 5
             as same_flag
           --
           , cast(c.count_addtocarts as double) as count_addtocarts
           , cast(c.count_addtowishlists as double) as count_addtowishlists
           , cast(c.count_productclicks as double) as count_productclicks
           , c.session_landing_page
           --
      from attributions a 
      left join dim_ga_sessions b on a.session_id = b.session_id  and a.event_date = b.event_date
      left join fct_ga_sessions c on a.session_id = c.session_id  and a.event_date = c.event_date
     )
where not coalesce(same_flag,false)