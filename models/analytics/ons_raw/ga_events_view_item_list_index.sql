{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1"],
    )
}}



select a.event_date
	   , a.event_timestamp_local
	   , a.event_timestamp_utc
	   , a.event_name
     , a.session_id
	   , b.session_id_adj
	   , a.user_id
     , a.item_list_id
     , a.item_list_name
     , a.item_id
     , a.item_list_index
     , a.gender
     , a.is_luxury
     , a.page_screen
     , a.active_filter
     --
     , b.data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ ref('tmp_ga_daily_raw') }} a
left join {{ ref('dim_ga_sessions') }} b
on a.event_date = b.event_date 
and a.session_id = b.session_id 
--
{% if is_incremental() %}
    and b.event_date >= {{var("start_dt_2")}}
{% endif %}
--
where a.event_name = 'view_item_list'