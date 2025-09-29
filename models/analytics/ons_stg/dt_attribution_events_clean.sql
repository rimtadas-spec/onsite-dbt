{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once"],
    )
}}



-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -8 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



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
and first_traffic_content  is null
)


-- There are some duplicates need to be removed. Sometimes in a session we have the same traffic source multiple times within a very short timeframe, and we dont want to count these duplicates. 
-- Let's check the previous traffic source, and also when this happened
,  attributions as (
select *
     , lag(event_traffic_source)   over w1 as prev_traffic_source
     , lag(event_traffic_campaign) over w1 as prev_traffic_campaign
     , lag(event_traffic_medium)   over w1 as prev_traffic_medium
     , lag(event_traffic_content)  over w1 as prev_traffic_content
	 --
	 , date_diff('second', lag(event_timestamp_utc) over w1, event_timestamp_utc) as seconds_to_prev
	 --
     , lead(event_timestamp_utc,1) over w2 as next_event_timestamp_utc
from attributions0
window w1 as (partition by user_id order by event_timestamp_utc, event_name asc)
     , w2 as (partition by event_date, session_id order by event_timestamp_utc)
)

, cust_data as (
	select a.*, ga_customer_id
	from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
	left join
	 {{ source('dat_core', 'dim_customer') }} b
	on a.webshop_customer_id = b.hyb_customer_id
	and report_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

-- get session dimesions data
, dim_ga_sessions as (
select event_date
     , session_id
     , max(user_id) as user_id
     , max(application_environment) as application_environment
     , max(application_country) as application_country
     , max(case when user_club = 'status_group_basic' then 'basic'
	 		 when user_club = 'status_group_10' then 'silver'
	 		 when user_club = 'status_group_20' then 'gold'
	 		 when user_club = 'status_group_30' then 'diamond'
	 		 else null
	   	  end) as user_club
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)


-- get engagement event data
, engagement as (
select event_date
     , session_id
     , event_name
     , event_timestamp_utc
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name in ('add_to_cart','add_to_wishlist','select_item')
)


-- get the landing page per session
, landing_page as (
select event_date
     , session_id
     , page_screen as session_landing_page
from {{ ref('ga_events_page_screen_views') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and page_screen_rank_asc = 1
group by 1,2,3
)


-- Create flag to check if the event is the same as previous, and within 5 seconds
-- we could probably adjust this up a bit, still to define -> no real rational to use 5 seconds instead of 10 or 30 
-- we also add a few session metrics from sessions fact that will be used in other reportings
-- finally we filter on the created flag
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , * 
from (
      select coalesce(a.user_id, b.user_id) as user_id
           , b.application_environment
           , b.application_country
           , case when lower(e.status_group) is null then 'na'
                         when lower(e.status_group) !='nostatus' then e.status_group
                         else 'na' end as user_club
           , a.event_date
           , a.session_id
           , a.event_timestamp_utc
           , a.next_event_timestamp_utc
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
      	   , coalesce(a.event_traffic_source   = a.prev_traffic_source   and 
                        a.event_traffic_campaign = a.prev_traffic_campaign and
                        a.event_traffic_medium   = a.prev_traffic_medium   and
                        coalesce(a.event_traffic_content,'na') = coalesce(a.prev_traffic_content,'na')  and --content has a lot of null values, so here we matched those, otherwise they are omitted
                        a.seconds_to_prev between 0 and 5
                       , false) as same_flag
           --
           , c.session_landing_page
           --
           , cast( count(case when d.event_name = 'add_to_cart'     then d.event_timestamp_utc end) as double) as count_addtocarts
           , cast( count(case when d.event_name = 'add_to_wishlist' then d.event_timestamp_utc end) as double) as count_addtowishlists
           , cast( count(case when d.event_name = 'select_item'     then d.event_timestamp_utc end) as double) as count_productclicks
           --
      from attributions a 
      left join dim_ga_sessions b on a.session_id = b.session_id and a.event_date = b.event_date
      left join landing_page    c on a.session_id = c.session_id and a.event_date = c.event_date
      left join engagement      d on a.session_id = d.session_id and a.event_date = d.event_date and d.event_timestamp_utc between a.event_timestamp_utc and coalesce(a.next_event_timestamp_utc, date('2099-01-01'))
      left join cust_data e on b.user_id = e.ga_customer_id 
      and a.event_date = e.report_date
      where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
      group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20
     )
where not same_flag