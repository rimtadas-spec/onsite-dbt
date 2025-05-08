{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2","once"],
    )
}}


with sign_up_events as (
select distinct
       event_date
     , session_id
     , event_name
     , invitation_campaign
     , cast(count(*) as double) as count_signup_completed_events
from {{ ref('ga_events') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-07-30') and {{var("end_dt_1")}}
{% endif %}
--
and event_name = 'sign_up_completed'
and regexp_like(invitation_campaign,'(?i)daba')
group by 1,2,3,4
)

, dim_ga_sessions as (
select event_date
     , session_id
     , operating_system
from {{ ref('dim_ga_sessions') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date >= {{var("start_dt_2")}}
{% else %}
    event_date between date('2024-07-30') and {{var("end_dt_1")}}
{% endif %}
)

select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.event_name
     , a.invitation_campaign
     , b.operating_system
     , sum(a.count_signup_completed_events) as count_signup_completed_events
from sign_up_events a
left join dim_ga_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
group by 1,2,3,4,5,6