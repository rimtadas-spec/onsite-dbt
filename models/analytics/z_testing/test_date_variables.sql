{{
    config(
	  schema='ons_analytics_sandbox',
      materialized='table',
      unique_key='run_dt',
      tags=["test"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}

{% set run_dt = cast_run_dt_to_varchar() %}


select --date({{var("run_dt")}}) as run_dt
	   {{ run_dt }} as run_dt
 	--  , {{var("start_dt_2")}} as start_dt_2
 	--  , {{var("start_dt_43")}} as start_dt_43
 	--  , {{var("start_dt_attr")}} as start_dt_attr
 	--  , {{var("end_dt_1")}} as end_dt_1

--select date( {{var("run_dt")}} ) as run_dt

-- select {{ run_dt }} as run_dt