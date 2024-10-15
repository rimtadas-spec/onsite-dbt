{{
    config(
      materialized='incremental',
      unique_key='event_date',
	  partition_by={'field': 'event_date','data_type': 'date'},
      cluster_by=["experiment_id"],
      tags=["starburst","level2"],
    )
}}



select event_date
	 , event_timestamp_local
	 , event_timestamp_utc
	 , event_name
	 , session_id
     , user_pseudo_id
	 , user_id
	 , experiment_id
     , variation_id
     , acq_anonymous_id 
     , ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ ref('ga_events') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-10-13') and {{var("end_dt_1")}}
{% endif %}
--
and event_name = 'assign_experiment'