{{
    config(
      materialized='incremental',
      unique_key='event_date',
	  partition_by={'field': 'event_date','data_type': 'date'},
      tags=["starburst","level2"],
    )
}}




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
	 , json_extract_scalar(i,'$.item_id') as item_id
	 , cast(json_extract_scalar(i,'$.item_list_index') as bigint) as item_list_index
	 , gender
	 , is_luxury
	 , page_screen
	 , active_filter
	 --
	 , ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ ref('ga_events_view_item_list') }}
   , unnest(items) as t(i)
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-01') and {{var("end_dt_1")}}
{% endif %}
--
and json_extract_scalar(i,'$.item_id') is not null