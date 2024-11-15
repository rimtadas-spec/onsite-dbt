{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2"],
    )
}}



select data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	 , event_timestamp_local
	 , event_timestamp_utc
	 , event_name
     , session_id
	 , session_id_adj
	 , user_id
     , item_id
     , item_list_id
     , item_list_name
     , split_part(item_list_name,'/',1) as item_list_name_1
     , split_part(item_list_name,'/',2) as item_list_name_2
     , split_part(item_list_name,'/',3) as item_list_name_3
	 , item_list_index
     , gender
     , is_luxury
     , page_screen
     , active_filter
     , case when active_filter is null then false
            when (active_filter like 'friendly_category%' and strpos(active_filter,',') = 0) then false
            when active_filter like '%object%' then false
            when active_filter like '%undefined%' then false
            else true
       end as active_filter_flag
     , search_source
from {{ ref('ga_events') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
and event_name = 'select_item'