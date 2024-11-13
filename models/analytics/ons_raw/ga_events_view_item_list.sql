{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1"],
    )
}}




select distinct
       a.event_date
     , a.event_timestamp_local
     , a.event_timestamp_utc
     , a.event_name
     , a.session_id
     , b.session_id_adj
     , a.user_id
     , a.item_list_id
     , a.item_list_name
     , a.gender
     , a.is_luxury
     , a.page_screen
     , a.active_filter
     -- count the total number of item list impressions
     , cast(count(*) as double) as count_item_list_impressions
     , b.data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ ref('tmp_ga_daily_raw') }} a
left join {{ ref('dim_ga_sessions') }} b
on a.event_date = b.event_date and a.session_id = b.session_id 
--
{% if is_incremental() %}
    and b.event_date >= {{var("start_dt_2")}}
{% endif %}
--
where a.event_name = 'view_item_list'
group by a.event_date
       , a.event_timestamp_local
       , a.event_timestamp_utc
       , a.event_name
       , a.session_id
       , b.session_id_adj
       , a.user_id
       , a.item_list_id
       , a.item_list_name
       , a.gender
       , a.is_luxury
       , a.page_screen
       , a.active_filter
       , b.data_source_




/*
select distinct
       event_date
     , event_timestamp_local
     , event_timestamp_utc
     , event_name
     , session_id
     , session_id_adj
     , user_id
     , item_list_id
     , item_list_name
     , gender
     , is_luxury
     , page_screen
     , active_filter
     --
     -- group all item_id impressions and their possitions in a single array per event
	 --, array_agg( json_object( 'item_id': item_id, 'item_list_index': item_list_index ) order by item_list_index ) as items
	--
     -- count the total number of item list impressions
     , cast(count(*) as double) as count_item_list_impressions
     --
     , ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ ref('ga_events_view_item_list_index') }}
group by event_date
       , event_timestamp_local
       , event_timestamp_utc
       , event_name
       , session_id
       , session_id_adj
       , user_id
       , item_list_id
       , item_list_name
       , gender
       , is_luxury
       , page_screen
       , active_filter
       , ga_source
*/