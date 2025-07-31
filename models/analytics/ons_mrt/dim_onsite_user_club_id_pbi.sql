{{
    config(
      materialized='table',
      unique_key=['user_club_id'],
      tags=["starburst","level10","many"],
    )
}}

{% set start_date = "'2024-01-01'" %}

select 
    cast(row_number() over (order by user_club) as int) as user_club_id
    , user_club
    , case when user_club like '%basic%' then 'basic'
when user_club like '%10%' then 'silver'
when user_club like '%20%' then 'gold'
when user_club like '%30%' then 'diamond'
else user_club end as customer_vip_level 
from {{ ref('view_session_metrics') }}
where 
    event_date >= date( {{ start_date }} )
group by user_club