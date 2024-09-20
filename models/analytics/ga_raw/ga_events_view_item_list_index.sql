{{
    config(
      unique_key='event_date',
	    partition_by={'field': 'event_date','data_type': 'date'},
      cluster_by=["item_list_name","item_list_index"],
      tags=["starburst","level1"],
    )
}}



select a.event_date
	   , cast(a.event_timestamp_utc at time zone 'Europe/Berlin' as timestamp(6)) as event_timestamp_local
	   , cast(a.event_timestamp_utc at time zone 'UTC' as timestamp(6)) as event_timestamp_utc
	   , a.event_name
     , a.session_id
	   , b.session_id_adj
	   , a.user_id
     , a.item_list_id
     , a.item_list_name
     , a.item_id
     , cast(a.item_list_index as bigint) as item_list_index
     , a.gender
     , coalesce(a.is_luxury,false) = true as is_luxury
     , a.page_screen
     , a.active_filter
     , b.ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ source('ga_daily_raw', 'tmp_daily_ga4_raw') }} a
left join {{ source('ga_daily_raw', 'ga_sessions_dim') }} b
on a.event_date = b.event_date and a.session_id = b.session_id 
--
{% if is_incremental() %}
    and b.event_date >= {{var("start_dt_2")}}
{% endif %}
--
where a.event_name = 'view_item_list'