{{
    config(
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
	 , screen_name_full
     , screen_name_clean
	 , page_full
     , page_clean
	 , page_screen
from {{ ref('ga_events') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-01') and {{var("end_dt_1")}}
{% endif %}
--
and event_name in ('screen_view','page_view')