{{
    config(
	  schema='ons_analytics_sandbox',
      materialized='table',
      unique_key='run_dt',
      tags=["test"],
	  on_schema_change='append_new_columns'
    )
}}


select date('{{var("run_dt")}}') as run_dt
 	 , {{var("start_dt_2")}} as start_dt_2
 	 , {{var("start_dt_43")}} as start_dt_43
 	 , {{var("start_dt_attr")}} as start_dt_attr
 	 , {{var("end_dt_1")}} as end_dt_1
