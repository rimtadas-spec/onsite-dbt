{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","growthbook","level8"],
    )
}}



-- get all experiment assignment data for the registration tests
with registration_experiment_assignment as (
select event_date
     , session_id
     , event_timestamp_utc as assign_experiment_timestamp_utc
     -- calculate the next assignment experiment timestamp -> if it doesn't exist returns null
     , lead(event_timestamp_utc,1) over (partition by event_date, session_id order by event_timestamp_utc) as next_assign_experiment_timestamp_utc
     -- calculate the last assignment experiument timestamp for each session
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
                          'testcountryattribute', -- dummy test
                          'ue1'                   -- dummy test
                         )
)

-- get all sessions that have a started registrations
, start_reg as (
select distinct
       event_date
     , session_id
from {{ ref('ga_events') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
and event_name in ('landing_form_registration', 'landing_registration')
)

-- get all sessions that have a successful registration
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

-- get session dimension data
, dim_ga_sessions as (
select event_date
     , session_id
     , start_timestamp_utc
     , user_id
from {{ ref('dim_ga_sessions') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
)

-- map the registration_id to the user_id, regardless of when it happened
, registration_id_mapped as (
select distinct
       a.registration_id
     , max(b.user_id) as user_id
from {{ ref('ga_events') }} a
left join dim_ga_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
--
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

-- get the activation timestamp per user_id
, user_activation as (
select distinct
       user_id
     , is_activated_account
     , customer_activation_timestamp_utc
     , cohort_timestamp_utc
from {{ ref('dim_user_session') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	event_date between {{var("start_dt_46")}} and {{var("end_dt_1")}}
{% else %}
	event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
)

-- final table after all joins
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , session_id
     , start_timestamp_utc
     , assign_experiment_timestamp_utc
     , acq_anonymous_id
     , experiment_id
     , variation_id
     , reg_successful_timestamp_utc
     , registration_id
     , user_id
     , is_activated_account
     , customer_activation_timestamp_utc
     , cohort_timestamp_utc
from (
      select ab.*
           , reg2.reg_successful_timestamp_utc
           , reg2.registration_id
           , reg3.user_id
           , dim.start_timestamp_utc
           , act.is_activated_account
           , act.customer_activation_timestamp_utc
           , act.cohort_timestamp_utc
           --
           -- flag which rows of data for each session need to be kept
           -- eg1 sessions that have a registration_id - keep the acq_anonymous_id that led to the suggessful registration (the only way to have a registration_id)
           -- eg2 sessions that don't have a registration_id - keep the last timestamp of the assign_experiment event - this should automatically adjust for sessions that may have 1 or many acq_anonymous_id values
           , case when reg2.registration_id is not null then reg2.reg_successful_timestamp_utc between ab.assign_experiment_timestamp_utc and coalesce(ab.next_assign_experiment_timestamp_utc,date('2099-01-01')) 
                  else ab.assign_experiment_timestamp_utc = ab.last_assign_experiment_timestamp_utc
             end as to_keep
           --
      from registration_experiment_assignment ab
      inner join start_reg              reg1 on ab.event_date = reg1.event_date and ab.session_id = reg1.session_id -- only sessions with started registration
      left join  successful_reg         reg2 on ab.event_date = reg2.event_date and ab.session_id = reg2.session_id
      left join  registration_id_mapped reg3 on reg2.registration_id = reg3.registration_id
      left join  dim_ga_sessions        dim  on ab.event_date = dim.event_date and ab.session_id = dim.session_id
      left join  user_activation        act  on reg3.user_id = act.user_id
     )
where to_keep = true
