{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level","many"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

{% set start_date = "'2025-05-01'" %}
{% set end_date = "'2025-05-01'" %}


with impressions as (
select event_date
     , session_id
     , session_id_adj
     , user_id
     , item_list_name
     , is_luxury
     , search_source
     --
     , min(event_timestamp_utc) as first_list_impression_timestamp_utc
     , min(case when active_filter_flag = true then event_timestamp_utc end) as first_list_impression_w_filter_timestamp_utc
     --
     , sum(count_item_list_impressions) as count_item_list_impressions
     , sum(case when active_filter_flag = true then count_item_list_impressions else 0 end) as count_item_list_impressions_w_filter
     --
from {{ ref('ga_events_view_item_list') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_list_name not like '%wishlist%'
and user_id is not null
group by 1,2,3,4,5,6,7
)


, clicks as (
select event_date
     , session_id
    --  , session_id_adj
     , user_id
     , item_list_name
     , is_luxury
     , item_id
     --
     , min(event_timestamp_utc) as first_list_click_timestamp_utc
     , min(case when active_filter_flag = true then event_timestamp_utc end) as first_list_click_w_filter_timestamp_utc
     --
     , count(event_timestamp_utc) as count_item_list_clicks
     , count(case when active_filter_flag = true then event_timestamp_utc end) as count_item_list_clicks_w_filter
     --
from {{ ref('ga_events_select_item') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
group by 1,2,3,4,5,6--,7
)


select a.*
     , b.item_id
     , b.first_list_click_timestamp_utc
     , b.first_list_click_w_filter_timestamp_utc
     , b.count_item_list_clicks
     , b.count_item_list_clicks_w_filter
from impressions a 
left join clicks b
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.item_list_name = b.item_list_name
and a.is_luxury = b.is_luxury
where a.session_id is not null -- added from me for testing
order by event_date, session_id, first_list_impression_timestamp_utc, first_list_click_timestamp_utc


-- MAYBE WE CAN RETHINK THIS MODEL A BIT
    -- AT THE MOMENT THERE IS AN ITEM_ID AGGREGATION BUT IS THAT REALLY NEEDED - IT SURE ISN'T USED IN THE CURRENT EXPLORE
    -- HOW ABOUT WE EXTRACT THE CLICK DATA ON ITEM_ID LEVEL, JOIN IT TO THE ADD-TO EVENTS AND PURCHASE EVENTS
    -- THEN AGGREGATE THE CLICK DATA ON SESSION LEVEL WITH THE TOTAL AND UNIQUE COUNTS PER LIST, IS_LUXURY
    -- THEN WE CAN PULL THE SAME AGGREGATION FOR THE IMPRESSION DATA
    -- AS THE DATA SHOULDN'T BE TOO LARGE, WE DON'T HAVE TO LIMIT OURSELVES TO THE FIRST LIST, OR?

    -- NOTE THE ABOVE DOESN'T WORK IF WE DON'T RETHINK THE VIEW-TO-* METRICS - IS THERE A DIFFERENT WAY TO
    -- ITEM_ID IS ALSO NEEDED FOR THE IMPRESSION WEIGHTED DISCOUNT RATES


----------------

with impressions as (
select event_date
     , session_id
     , session_id_adj
     , user_id
     , item_list_name
     , is_luxury
     , search_source
     --
     , min(event_timestamp_utc) as first_list_impression_timestamp_utc
     , min(case when active_filter_flag = true then event_timestamp_utc end) as first_list_impression_w_filter_timestamp_utc
     --
     , sum(count_item_list_impressions) as count_item_list_impressions
     , sum(case when active_filter_flag = true then count_item_list_impressions else 0 end) as count_item_list_impressions_w_filter
     --
from {{ ref('ga_events_view_item_list') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_list_name not like '%wishlist%'
and user_id is not null
group by 1,2,3,4,5,6,7
)