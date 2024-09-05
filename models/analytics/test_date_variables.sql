{{
    config(
      materialized='incremental',
      unique_key='run_dt',
      incremental_strategy='delete+insert',
      tags=["ga4", "starburst", "level1"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}

 select date({{var("run_dt")}}) as run_dt
 	 , {{var("start_dt_2")}} as start_dt_2
 	 , {{var("start_dt_43")}} as start_dt_43
 	 , {{var("start_dt_attr")}} as start_dt_attr
 	 , {{var("end_dt_1")}} as end_dt_1

--select date( {{var("run_dt")}} ) as run_dt