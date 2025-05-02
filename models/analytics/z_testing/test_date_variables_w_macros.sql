{{
    config(
	  schema='ons_analytics_sandbox',
      materialized='incremental',
      incremental_strategy= 'delete+insert',
      unique_key='run_date',
      tags=["test"],
	  on_schema_change='append_new_columns'
    )
}}


{% if is_incremental() %}

    {% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    {% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
    {% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}

{% else %}

    {% set run_date = "'2025-01-01'" %}
    {% set start_date = "'2025-01-01'"  %}
    {% set end_date = "'2025-01-01'"  %}

{% endif %}


select date( {{ run_date }} ) as run_date
     , date( {{ start_date }} ) as start_date
     , date( {{ end_date }} ) as end_date

