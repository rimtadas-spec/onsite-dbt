{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level2","once"],
	  on_schema_change='append_new_columns',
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


WITH page_sequence AS (
  SELECT 
      event_date,
      user_id,
      session_id,
      event_timestamp_utc,
      page_screen,
      event_name,
      element,
      LAG(page_screen) OVER (PARTITION BY session_id ORDER BY event_timestamp_utc) AS prev_page
  FROM {{ ref('ga_events') }} ge 
  WHERE event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)
, flags as (
SELECT distinct
    event_date,
    user_id,
    max((page_screen = '/reactivate_account.htm' 
          OR page_screen = 'reactivate account')) AS visit_parking_lot_page,

    
    max(event_name = 'click_element' 
          AND (element = 'reactivation button' OR element = 'reactivation_request_click') ) AS click_button_reactivate

FROM page_sequence
group by 1,2
)
select (cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc,
* from flags
where visit_parking_lot_page