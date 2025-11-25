{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2"],
    )
}}


-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}


-- extract the page and screen view events
-- we noticed that sometimes at a session reactivation, there might not be a page or a screen view
-- this also happens in the apps, when users go from the upper funnel to checkout
-- to account for this we also extract the session_start event where the page_screen dimension has a populated value
with page_screen_views as (
select data_source_
     , event_date
	 , event_timestamp_local
	 , event_timestamp_utc
	 , event_name
	 , session_id
	 , session_id_adj
	 , user_id
	 , screen_name_full
     , screen_name_clean
	 , page_full
     , page_clean
	 , page_screen
	 -- create helper columns for the filtration process
	 , case when event_name = 'session_start' then event_timestamp_utc end as session_start_event_timestamp_utc
	 , case when event_name = 'session_start' then page_screen end as session_start_page_screen
	 , case when event_name in ('screen_view','page_view') then event_timestamp_utc end as view_event_timestamp_utc
	 , case when event_name in ('screen_view','page_view') then page_screen end as view_page_screen
	 --
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and (
     event_name in ('screen_view','page_view')
	 or
	 (event_name = 'session_start' and page_screen is not null)
	)
)


-- identify the first page/screen and timestamp for the session start event and for the page/scree view events
, first_per_session as (
select event_date
	 , session_id
	 , min(session_start_event_timestamp_utc) as first_session_start_event_timestamp_utc
	 , array_agg(session_start_page_screen  order by session_start_event_timestamp_utc)[1] as first_session_start_page_screen
	 , min(view_event_timestamp_utc) as first_view_event_timestamp_utc
	 , array_agg(view_page_screen  order by view_event_timestamp_utc)[1] as first_view_page_screen
from page_screen_views
group by 1,2
)


-- join to base data and filter
, page_screen_views_filtered as (
select *
	 -- create helper columns used for the page_screen ranking
     , case when page_screen != coalesce(lag(page_screen,1) over (partition by event_date, session_id order by event_timestamp_utc), 'entrance') then page_screen end as page_screen_flow
     , case when page_screen != coalesce(lag(page_screen,1) over (partition by event_date, session_id_adj order by event_timestamp_utc), 'entrance') then page_screen end as page_screen_flow_adj
from (
      select a.*
           , b.first_session_start_event_timestamp_utc
           , b.first_session_start_page_screen
           , b.first_view_event_timestamp_utc
           , b.first_view_page_screen
		   -- flag the rows to keep
           , case when a.event_name = 'session_start' and b.first_session_start_page_screen = b.first_view_page_screen then 0 else 1 end as to_keep
      from page_screen_views a
      left join first_per_session b on a.event_date = b.event_date and a.session_id = b.session_id
     )
where to_keep = 1
)


-- rank page_screen on session_id level
-- when a page/screen repeats, we hold the rank
, page_screen_rank as (
select event_date
     , event_timestamp_utc
     , coalesce(lead(event_timestamp_utc,1) over w1, event_timestamp_utc) as next_event_timestamp_utc
     , session_id
     , page_screen
     , page_screen_flow
     , row_number() over w1 as page_screen_rank_asc
     , row_number() over w2 as page_screen_rank_desc
from page_screen_views_filtered
where page_screen_flow is not null
window w1 as (partition by event_date, session_id order by event_timestamp_utc)
     , w2 as (partition by event_date, session_id order by event_timestamp_utc desc)
)


-- rank page_screen on session_id_adj level
-- when a page/screen repeats, we hold the rank
, page_screen_rank_adj as (
select event_date
     , event_timestamp_utc
     , coalesce(lead(event_timestamp_utc,1) over w1, event_timestamp_utc + interval '2' second) as next_event_timestamp_utc
     , session_id_adj
     , page_screen
     , page_screen_flow_adj
     , row_number() over w1 as page_screen_rank_adj_asc
     , row_number() over w2 as page_screen_rank_adj_desc
from page_screen_views_filtered
where page_screen_flow is not null
window w1 as (partition by event_date, session_id_adj order by event_timestamp_utc)
     , w2 as (partition by event_date, session_id_adj order by event_timestamp_utc desc)
)


-- join ranks to filtered base data to create the final output table
select a.data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.event_timestamp_local
     , a.event_timestamp_utc
	 -- the event name is recoded based on whether the screen or the page name is populated (it's always either or)
	 , case when a.event_name = 'session_start' and a.screen_name_clean is not null then 'screen_view'
	 		when a.event_name = 'session_start' and a.page_clean is not null then 'page_view'
	 		else a.event_name
	   end as event_name
     , a.session_id
     , a.session_id_adj
     , a.user_id
     , a.screen_name_full
     , a.screen_name_clean
     , a.page_full
     , a.page_clean
     , a.page_screen
     , cast(rk1.page_screen_rank_asc as bigint) as page_screen_rank_asc
     , cast(rk1.page_screen_rank_desc as bigint) as page_screen_rank_desc
     , cast(rk2.page_screen_rank_adj_asc as bigint) as page_screen_rank_adj_asc
     , cast(rk2.page_screen_rank_adj_desc as bigint) as page_screen_rank_adj_desc
	 --
from page_screen_views_filtered a
--
left join 
     page_screen_rank rk1 
on a.event_date = rk1.event_date
and a.session_id = rk1.session_id
and a.page_screen = rk1.page_screen
and a.event_timestamp_utc between rk1.event_timestamp_utc and rk1.next_event_timestamp_utc
--
left join 
     page_screen_rank_adj rk2
on a.event_date = rk2.event_date
and a.session_id_adj = rk2.session_id_adj
and a.page_screen = rk2.page_screen
and a.event_timestamp_utc between rk2.event_timestamp_utc and rk2.next_event_timestamp_utc
