{{
    config(
	  schema='ons_analytics_sandbox',
      materialized='table',
      unique_key='run_dt',
      tags=["test"],
	  on_schema_change='append_new_columns'
    )
}}


{% set run_date = var("run_date") %}
{% set start_date = var("start_date_2") %}
-- {% set end_date = var("end_dt_1") %}


select date('{{var("run_dt")}}') as run_dt
 	 , {{var("start_dt_2")}} as start_dt_2
 	 , {{var("start_dt_43")}} as start_dt_43
 	 , {{var("start_dt_attr")}} as start_dt_attr
 	 , {{var("end_dt_1")}} as end_dt_1
	 --
	 , '' 
	 --
	 , date( {{ run_date }} ) as run_date
	 , date( {{ start_date }} ) as start_date
	 , {{ start_date }} as start_date
	 --
	 , date_add('day', -2, {{ start_date }} ) as start_dt_2_2
	 
