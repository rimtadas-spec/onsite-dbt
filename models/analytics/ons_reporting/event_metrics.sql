{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2"],
    )
}}


-- setup date variables
{% set start_date = var("start_dt_2") %}
{% set end_date   = var("end_dt_1") %}


with dim_ga_sessions as (
select event_date
     , session_id
     , user_id
     , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
     , device_category
     , coalesce(case when regexp_like(application_environment,'web') then 'NoAppVersion' else application_version end, 'NoAppVersion') as application_version
     , application_country
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.event_name
     , b.application_environment
     , b.device_category
     , b.application_version
     , b.application_country
     , cast( count(distinct a.event_timestamp_utc) as double) as count_events
     , cast( count(distinct a.session_id) as double) as unique_sessions
     , cast( count(distinct a.user_id) as double) as unique_users
from {{ ref('tmp_ga_daily_raw') }} a
left join 
	 dim_ga_sessions b
on a.event_date = b.event_date 
and a.session_id = b.session_id
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7
