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
and cast(b.message_time at time zone 'UTC' as timestamp(6)) between a.start_timestamp and a.last_timestamp
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and date(cast(b.message_time at time zone 'UTC' as timestamp(6))) between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	and date(cast(b.message_time at time zone 'UTC' as timestamp(6))) between date('2024-08-01') and {{var("end_dt_1")}}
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

, frontend_registration_experiment_assignment as (
select event_date
     , user_id
     , acq_anonymous_id
     , registration_id
	, experiment_id
	, variation_id
from {{ ref('dim_registration_experiment_assignment') }}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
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
