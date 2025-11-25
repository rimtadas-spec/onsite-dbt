{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2"],
    )
}}


-- setup date variables
{% if is_incremental() %}

    {% set start_date = var("start_dt_2") %}
    {% set end_date = var("end_dt_1") %}

{% else %}

    {% set start_date = "'2024-10-13'" %}
    {% set end_date = var("end_dt_1") %}

{% endif %}



select data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	 , event_timestamp_local
	 , event_timestamp_utc
	 , event_name
	 , session_id
     , session_id_adj
     , user_pseudo_id
	 , user_id
	 , experiment_id
     , variation_id
     , acq_anonymous_id
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'assign_experiment'