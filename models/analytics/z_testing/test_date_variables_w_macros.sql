{{
    config(
	  schema='ons_analytics_sandbox',
      materialized='table',
      unique_key='run_dt',
      tags=["test"],
	  on_schema_change='append_new_columns'
    )
}}


{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
{% set start_date = "dateadd('day', " ~ -2 ~ ", " ~ run_date ~ ")" %}
{% set end_date = "dateadd('day', " ~ -1 ~ ", " ~ start_date ~ ")" %}

select date( {{ run_date }} ) as run_date
     , date( {{ start_date }} ) as start_date
     , date( {{ end_date }} ) as end_date