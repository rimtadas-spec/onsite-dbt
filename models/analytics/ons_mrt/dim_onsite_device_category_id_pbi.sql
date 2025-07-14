{{
    config(
      materialized='table',
      unique_key=['application_country_id'],
      tags=["starburst","level10","many"],
    )
}}

{% set start_date = "'2024-01-01'" %}

select 
    cast(row_number() over (order by device_category) as int) as device_category_id
    , device_category
from {{ ref('view_session_metrics') }}
where 
    event_date >= date( {{ start_date }} )
group by device_category