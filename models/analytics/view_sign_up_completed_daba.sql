{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","view","level1"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}



select distinct
       a.event_date
     , a.event_name
     , a.invitation_campaign
     , b.operating_system
     , cast(count(*) as double) as count_signup_completed_events
from {{ ref('raw_ga_events') }} a
left join 
     {{ source('ga_daily_raw', 'ga_sessions_dim') }} b 
on a.event_date = b.event_date and a.session_id = b.session_id 
-- if incremental, don't run the full ga_sessions_dim table
{% if is_incremental() %}
	and b.event_date >= {{var("start_dt_2")}}
{% endif %}
--
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2024-07-30') and {{var("end_dt_1")}}
{% endif %}
and a.event_name = 'sign_up_completed'
and regexp_like(a.invitation_campaign,'(?i)daba')
group by 1,2,3,4