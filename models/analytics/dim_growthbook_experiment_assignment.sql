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



select distinct
	   a.event_date
	 , a.user_id
	--  , a.session_id
	--  , concat(a.user_id, '__',a.session_id) as user_id
	 , b.experiment_id
	 , cast(b.variation_id as varchar) as variation_id
from {{ source('ons_analytics_mrt', 'dim_user_session') }} a
inner join 
	 {{ source('dat_kafka_stg', 'stg_webshop_abtesting_experimentassigned') }} b 
on a.user_id = b.salted_hashed_webshop_account_id 
and b.message_time between a.start_timestamp and a.last_timestamp
-- adapt the date period depending on whether the load is incremental or not - no need to read the full table for the join
{% if is_incremental() %}
	and date(b.message_time) between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
	and date(b.message_time) between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}