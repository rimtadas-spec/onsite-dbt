{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["starburst","growthbook", "level8"],
	  on_schema_change='append_new_columns',
    )
}}
with min_start as (
select user_id
, experiment_id
, variation_id
, min(event_timestamp_utc) as event_timestamp_utc
from {{ ref('ga_events_assign_experiment') }}
where acq_anonymous_id is null
and 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
group by 1,2,3
)
, final_assignment as (
select distinct a.*
, session_id_adj
from min_start a
inner join {{ ref('ga_events_assign_experiment') }}  b
on a.user_id = b.user_id
and a.experiment_id = b.experiment_id 
and a.variation_id = b.variation_id 
and a.event_timestamp_utc = b.event_timestamp_utc 

)


--####### BACKEND EXPERIMENT ASSIGNMENT #######--
select distinct
       cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , cast((( cast ( at_timezone ( with_timezone (message_time, 'Europe/Berlin'),  'UTC')as timestamp (6))))as timestamp(6)) as message_time_utc
     , a.event_date
     , a.start_timestamp_utc
     , a.last_timestamp_utc
     , a.user_id
     , b.experiment_id
     , cast(b.variation_id as varchar) as variation_id
     , session_id_adj
     , 'backend' as test_type
from {{ ref('dim_user_session') }} a
inner join 
	{{ source('dat_kafka_stg', 'stg_webshop_abtesting_experimentassigned') }}  b
on a.user_id = b.salted_hashed_webshop_account_id 
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and date(cast( cast ( at_timezone ( with_timezone (message_time, 'Europe/Berlin'),  'UTC')as timestamp (6))as timestamp(6))) between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	and date(cast( cast ( at_timezone ( with_timezone (message_time, 'Europe/Berlin'),  'UTC')as timestamp (6))as timestamp(6))) between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
and date(cast( cast ( at_timezone ( with_timezone (message_time, 'Europe/Berlin'),  'UTC')as timestamp (6))as timestamp(6))) >= date'2024-09-01'
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}

union all

select distinct
       cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_timestamp_utc as message_time_utc
     , a.event_date
     , a.start_timestamp_utc
     , a.last_timestamp_utc
     , b.user_id
     , b.experiment_id
     , cast(b.variation_id as varchar) as variation_id
     , b.session_id_adj
     , 'GA' as test_type
from {{ ref('dim_user_session') }}  a
inner join 
	 {{ ref('ga_events_assign_experiment') }} b
on a.session_id_adj = b.session_id_adj
and acq_anonymous_id is null
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}