{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4"],
    )
}}

-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -45 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -31 ~ ", date(" ~ run_date ~ ") )" %}


--this table contains all the product clicks and the pdp view which does not have a product click before that.

with  select_item_events as (
--all product clicks
select distinct event_name
     , event_date
     , session_id
     , session_id_adj
     , user_id
     , event_timestamp_utc
     , item_id
     , regexp_extract(item_id,'^\d+') as product_id
     , case when regexp_like(item_id,'__') then regexp_extract(item_id,'\d+$') end as product_color_code
     , item_list_name
     , item_list_id
     , item_list_index
     , gender as item_list_gender
     , is_luxury as item_list_is_luxury
     , coalesce(active_filter,'undefined') as active_filter
     , active_filter_flag
     , page_screen
     , search_source
     , item_list_name_1
     , item_list_name_2
     , item_list_name_3
from  {{ ref('ga_events_select_item') }}--iceberg.ons_analytics_raw.ga_events_select_item
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and session_id is not null
and item_id is not null
)


-- get view_item data
, view_item_events as (
select distinct event_name
     , event_date
     , session_id
     , session_id_adj
     , user_id
     , event_timestamp_utc
     , item_id
     , regexp_extract(item_id,'^\d+') as product_id
     , case when regexp_like(item_id,'__') then regexp_extract(item_id,'\d+$') end as product_color_code
     , null as item_list_name
     , null as item_list_id
     , null as item_list_index
     , null as item_list_gender
     , null as item_list_is_luxury
     , null as active_filter
     , null as active_filter_flag
     , page_screen
     , null as search_source
     , null as item_list_name_1
     , null as item_list_name_2
     , null as item_list_name_3
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'view_item'
and session_id is not null
-- only events that have a correctly formatted item_id
and regexp_like(item_id,'^\d+$|^\d+__')

)

--getting view item data without select item
, view_item_wo_select_item as (
select event_name
     , event_date
     , session_id
     , session_id_adj
     , user_id
     , event_timestamp_utc
     , item_id
     , product_id
     , product_color_code
     , null as item_list_name
     , null as item_list_id
     , null as item_list_index
     , null as item_list_gender
     , null as item_list_is_luxury
     , null as active_filter
     , null as active_filter_flag
     , page_screen
     , null as search_source
     , null as item_list_name_1
     , null as item_list_name_2
     , null as item_list_name_3
from (
select a.event_name
     , a.event_date
     , a.session_id
     , a.session_id_adj
     , a.user_id
     , a.event_timestamp_utc
     , a.item_id
     , a.product_id
     , a.product_color_code
     , a.page_screen
	 , count(distinct p.item_id) as select_item_before_session
from view_item_events a
left join
	 select_item_events p 
on a.event_date = p.event_date
and a.session_id = p.session_id
and a.product_id = p.product_id
and (a.event_timestamp_utc + interval '10' second) > p.event_timestamp_utc -- the click has to be before in the session. We add 10 seconds to the view timestamp, as in quite a few cases the product view and productclick might happen at the same time 
and p.item_list_name is not null -- exclude not set clicks 

group by 1,2,3,4,5,6,7,8,9,10
)
where select_item_before_session = 0
)

--merging both the data and getting exnriched product clicks
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, * from view_item_wo_select_item
union all
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, * from select_item_events
