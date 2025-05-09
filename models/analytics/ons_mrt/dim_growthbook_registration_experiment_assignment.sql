{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","growthbook","level8","once","many"],
    )
}}



-- get all experiment assignment data for the registration tests
with registration_experiment_assignment as (
select distinct
       event_date
     , session_id
     , experiment_id
     , cast(variation_id as varchar) as variation_id
     -- calcualte the first exposure timestamp per session_id, experiment_id and variation_id
     , min(event_timestamp_utc) as assign_experiment_timestamp_utc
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
group by 1,2,3,4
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
and a.registration_id is not null
and a.user_id is not null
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

-- identify sessions with duplicate assignment
, dups as (
select *
from (
      select distinct
             event_date
           , session_id
           , experiment_id
           , count(distinct variation_id) as no_of_variations
      from registration_experiment_assignment
      group by 1,2,3
     )
where no_of_variations > 1
)

-- final table after all joins
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
     , session_id
     , start_timestamp_utc
     , assign_experiment_timestamp_utc
     , experiment_id
     , variation_id
     , reg_successful_timestamp_utc
     , registration_id
     , user_id
     , is_activated_account
     , customer_activation_timestamp_utc
     , cohort_timestamp_utc
     , with_duplication_assignemnt
from (
      select ab.*
           , reg2.reg_successful_timestamp_utc
           , reg2.registration_id
           , reg3.user_id
           , dim.start_timestamp_utc
           , act.is_activated_account
           , act.customer_activation_timestamp_utc
           , act.cohort_timestamp_utc
           , dups.session_id is not null with_duplication_assignemnt
      from registration_experiment_assignment ab
      inner join start_reg              reg1 on ab.event_date = reg1.event_date and ab.session_id = reg1.session_id -- only sessions with started registration
      left join  successful_reg         reg2 on ab.event_date = reg2.event_date and ab.session_id = reg2.session_id
      left join  registration_id_mapped reg3 on reg2.registration_id = reg3.registration_id
      left join  dim_ga_sessions        dim  on ab.event_date = dim.event_date and ab.session_id = dim.session_id
      left join  user_activation        act  on reg3.user_id = act.user_id
      left join  dups                   dups on ab.event_date = dups.event_date and ab.session_id = dups.session_id and ab.experiment_id = dups.experiment_id
     )
