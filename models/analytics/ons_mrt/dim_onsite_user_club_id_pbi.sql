{{
    config(
      materialized='table',
      unique_key=['application_country_id'],
      tags=["starburst","level10","many"],
    )
}}

{% set start_date = "'2024-01-01'" %}

select 
    row_number() over (order by user_club) as user_club_id
    , user_club
from {{ ref('view_session_metrics') }}
where 
    event_date >= date( {{ start_date }} )
group by user_club