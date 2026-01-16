{{
    config(
      materialized='incremental',
      unique_key='event_date',
      tags=["starburst","level2"],
    )
}}


-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.event_date
     , a.user_pseudo_id
     , b.first_traffic_source
     , b.first_traffic_medium
     , b.first_traffic_campaign
     , cast(count(case when a.event_name = 'join_waitlist' then a.event_timestamp_utc end) as double) as count_join_list
     , cast(count(case when a.event_name = 'landing_form_registration' then a.event_timestamp_utc end) as double) as count_initiate_reg
     , cast(count(case when a.event_name = 'successful_user_registration' then a.event_timestamp_utc end) as double) as count_success
from {{ ref('ga_events') }} a
left join
     {{ ref('dim_ga_sessions') }} b
on a.event_date = b.event_date
and a.session_id = b.session_id
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6
having count(case when a.event_name = 'join_waitlist' then a.event_timestamp_utc end) > 0