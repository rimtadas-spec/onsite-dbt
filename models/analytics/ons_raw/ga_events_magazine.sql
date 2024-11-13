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
	 , page_full
	 , screen_name_full
	 , page_screen
	 , item_list_name
from {{ ref('ga_events') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
and (regexp_like(coalesce(screen_name_full, page_full),'(?i)magazine|styla') or regexp_like(item_list_name,'(?i)magazine'))
