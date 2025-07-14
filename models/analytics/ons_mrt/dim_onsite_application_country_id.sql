{{
    config(
      materialized='table',
      unique_key=['application_country_id'],
      tags=["starburst","level10","many"],
    )
}}

{% set start_date = "'2024-01-01'" %}

select 
    row_number() over (order by application_country) as application_country_id
    , application_country
from {{ ref('view_session_metrics') }}
where 
    event_date >= date( {{ start_date }} )
group by application_country
having length(application_country) = 2