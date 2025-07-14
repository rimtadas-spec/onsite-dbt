{{
    config(
      materialized='table',
      unique_key=['application_environment_id'],
      tags=["starburst","level10","many"],
    )
}}

{% set start_date = "'2024-01-01'" %}

select cast(case when regexp_like(application_environment,'(?i)web') then 1
	    when regexp_like(application_environment,'(?i)app_i') then 2
	    when regexp_like(application_environment,'(?i)app_android') then 3
	    else 999 end as int) as application_environment_id
, case when regexp_like(application_environment,'(?i)web') then 'web_browser'
	    when regexp_like(application_environment,'(?i)app_i') then 'app_ios'
	    when regexp_like(application_environment,'(?i)app_android') then 'app_android'
	    else 'undefined' end as application_environment
, case when regexp_like(application_environment,'(?i)web') then 'web'
	   when regexp_like(application_environment,'(?i)app_i') then 'app'
	   when regexp_like(application_environment,'(?i)app_android') then 'app'
	   else 'undefined' end as application_environment_grp
	    
from {{ ref('view_session_metrics') }}
where event_date >= date( {{ start_date }} )
group by 1,2,3