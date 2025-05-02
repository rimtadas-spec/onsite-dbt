{{
    config(
	  schema='ons_analytics_sandbox',
      materialized='incremental',
      incremental_strategy= 'delete+insert',
      unique_key='report_date',
      tags=["test"],
	    on_schema_change='append_new_columns',
      post_hook="DELETE FROM {{ this }} WHERE report_date BETWEEN '{{ start_date_ty.strftime('%Y-%m-%d') }}' AND '{{ start_date_ty.strftime('%Y-%m-%d') }}'"
    )
}}



-- run_date this year
{% set run_date_ty = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}

-- run_date last year - not the same exact date but rather the equivalant date - the logic is taken from dim_date
{% set run_date_ly = "case when day_of_week(date_add('year',-1,date(" ~ run_date_ty ~ "))) > day_of_week(date(" ~ run_date_ty ~ "))
                           then date_add('day', day_of_week(date(" ~ run_date_ty ~ ")) ,date_add('day', 6, date_trunc('week', date_add('year',-1,date(" ~ run_date_ty ~ ")))))
                           else date_add('day', day_of_week(date(" ~ run_date_ty ~ "))-1, date_trunc('week', date_add('year',-1,date(" ~ run_date_ty ~ "))))
                      end"
%}

-- start and end dates this year
{% set start_date_ty = "date_add('day', " ~ -91 ~ ", date(" ~ run_date_ty ~ ") )" %}
{% set end_date_ty = "date_add('day', " ~ -1 ~ ", date(" ~ run_date_ty ~ ") )" %}

-- start and end dates last year
{% set start_date_ly = "date_add('day', " ~ -91 ~ ", date(" ~ run_date_ly ~ ") )" %}
{% set end_date_ly = "date_add('day', " ~ -1 ~ ", date(" ~ run_date_ly ~ ") )" %}


{{ log('run_date_ty: ' ~ run_date_ty, info=True) }}
{{ log('start_date_ty: ' ~ start_date_ty, info=True) }}
{{ log('end_date_ty: ' ~ end_date_ty, info=True) }}
{{ log('start_date_ly: ' ~ start_date_ly, info=True) }}
{{ log('end_date_ly: ' ~ end_date_ly, info=True) }}


select report_date
from iceberg.dat_core.dim_date 
where (
       report_date between date( {{ start_date_ty }} ) and date( {{ end_date_ty }} )
        or
       report_date between date( {{ start_date_ly }} ) and date( {{ end_date_ly }} )
      )

