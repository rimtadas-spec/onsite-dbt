{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2"],
    )
}}



-- setup date variables
{% if is_incremental() %}

    {% set start_date = var("start_dt_2") %}
    {% set end_date = var("end_dt_1") %}

{% else %}

    {% set start_date = "'2025-01-01'" %}
    {% set end_date = var("end_dt_1") %}

{% endif %}


-- extract the page and screen view events
-- we noticed that sometimes at a session reactivation, there might not be a page or a screen view
-- to account for this we also extract the session_start event where the page_screen dimension has a populated value
-- the event name is recoded based on whether the screen or the page name is populated (it's always either or)
select data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	 , event_timestamp_local
	 , event_timestamp_utc
	 , case when screen_name_clean is not null then 'screen_view'
	 		when page_clean is not null then 'page_view'
	 		else event_name
	   end as event_name
	 , session_id
	 , session_id_adj
	 , user_id
	 , screen_name_full
     , screen_name_clean
	 , page_full
     , page_clean
	 , page_screen
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and (
     event_name in ('screen_view','page_view')
	 or
	 (event_name = 'session_start' and page_screen is not null)
	)