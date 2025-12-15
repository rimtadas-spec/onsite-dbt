{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2"],
    )
}}


-- setup date variables
{% set start_date = var("start_dt_2") %}
{% set end_date   = var("end_dt_1") %}


select data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	 , event_timestamp_local
	 , event_timestamp_utc
     , event_name
     , session_id
     , session_id_adj
     , user_id
     , registration_id
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
--
-- select the activation event based on the time period
-- 1. we didn't send the sign_up_completed event fully for the period 03.05.2025 - 05.05.2025
-- 2. use sign_up completed before 23.06.2025 - this is an arbitrary date before the rollout of SSO
-- this is needed because of tracking issues 
{% if (start_date >= "'2025-05-03'" and start_date <= "'2025-05-05'") or start_date >= "'2025-06-23'" %}
    and event_name = 'set_password_form'
    and registration_id is not null
{% else %}
    and event_name = 'sign_up_completed'
{% endif %}


