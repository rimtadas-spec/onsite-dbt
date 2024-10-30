{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["starburst","growthbook", "level2"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}


--####### BACKEND EXPERIMENT ASSIGNMENT #######--
with backend_experiment_assignment as (
select distinct
	   a.event_date
	 , a.user_id
     , null as acq_anonymous_id
     , null as registration_id
	 , b.experiment_id
	 , cast(b.variation_id as varchar) as variation_id
from {{ ref('dim_user_session') }} a
inner join 
	 {{ source('dat_kafka_stg', 'stg_webshop_abtesting_experimentassigned') }} b 
on a.user_id = b.salted_hashed_webshop_account_id 
and b.message_time between a.start_timestamp and a.last_timestamp
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and date(b.message_time) between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	and date(b.message_time) between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
)

--####### BACKEND EXPERIMENT ASSIGNMENT END #######--





--####### FRONTEND REGISTRATION EXPERIMENT ASSIGNMENT #######--
, registration_experiment_assignment as (
select event_date
     , session_id
     , event_timestamp_utc as assign_experiment_timestamp_utc
     , lead(event_timestamp_utc,1) over (partition by event_date, session_id order by event_timestamp_utc) as next_assign_experiment_timestamp_utc
     , max(event_timestamp_utc) over (partition by event_date, session_id, experiment_id) as last_assign_experiment_timestamp_utc
     , acq_anonymous_id
     , experiment_id
     , cast(variation_id as varchar) as variation_id
from {{ ref('ga_events_assign_experiment') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
and acq_anonymous_id is not null -- registration tests
and experiment_id not in (
                          'ue65',                 -- problematic test
                          'testcountryattribute', -- dummy test
                          'ue1'                   -- dummy test
                         )
)


, successful_reg as (
select distinct
       event_date
     , session_id
     , event_timestamp_utc as reg_successful_timestamp_utc
     , registration_id
from {{ ref('ga_events') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
and event_name = 'successful_user_registration'
)


, registration_id_mapped as (
select distinct
       a.registration_id
     , max(b.user_id) as user_id
from {{ ref('ga_events') }} a
left join 
	 {{ source('ga4', 'ga4_sessions_dim') }} b
on a.event_date = b.event_date and a.session_id = b.session_id
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
and a.event_name = 'landing_activate_account_registration'
group by 1
)


, frontend_registration_experiment_assignment as (
select event_date
     , user_id
     , acq_anonymous_id
     , registration_id
	 , experiment_id
	 , variation_id
from (
      select a.*
           , c.user_id
           , b.reg_successful_timestamp_utc
           , b.registration_id
           --
           -- flag which rows of data for each session need to be kept
           -- eg1 sessions that have a registration_id - keep the acq_anonymous_id that led to the suggessful registration (the only way to have a registration_id)
           -- eg2 sessions that don't have a registration_id - keep the last timestamp of the assign_experiment event - this should automatically adjust for sessions that may have 1 or many acq_anonymous_id values
           , case when b.registration_id is not null then b.reg_successful_timestamp_utc between a.assign_experiment_timestamp_utc and coalesce(a.next_assign_experiment_timestamp_utc,date('2099-01-01')) 
                  else a.assign_experiment_timestamp_utc = a.last_assign_experiment_timestamp_utc
             end as to_keep
      from registration_experiment_assignment a
      left join successful_reg b on a.event_date = b.event_date and a.session_id = b.session_id
      left join registration_id_mapped c on b.registration_id = c.registration_id
     )
where to_keep = true
)

--####### FRONTEND REGISTRATION EXPERIMENT ASSIGNMENT END #######--




--####### APPEND ALL DATA TOGETHER #######--

select 'starburst' as data_source_
     , 'backend' as test_type
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , * 
from backend_experiment_assignment

union all

select 'ga4' as data_source_
     , 'frontend - registration' as test_type
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , * 
from frontend_registration_experiment_assignment
