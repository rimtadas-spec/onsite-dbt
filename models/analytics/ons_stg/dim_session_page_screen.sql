{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3"],
    )
}}

with pageflow as (
SELECT 
      session_id_adj
    , event_date
    , array_agg(       -- function to aggregate values into an array
        CASE WHEN page_screen NOT IN ('filter', 'sort') 
        THEN page_screen END -- Filter out 'filter' and 'sort'
        ORDER BY event_timestamp_utc
    ) AS page_screen_view_array
FROM {{ ref('ga_events_page_screen_views') }}
{% if is_incremental() %}
    where event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    where event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
and page_screen is not null 
GROUP BY session_id_adj, event_date
)
,landing_page as (
select session_id_adj
     , event_date
     , min(case when rk_first = 1 then page_screen end) as session_landing_page
     , min(case when rk_last = 1 then page_screen end) as session_exit_page
from (
      select session_id_adj
           , event_date
           , page_screen
           , row_number() over (partition by session_id_adj, event_date order by event_timestamp_utc) as rk_first
           , row_number() over (partition by session_id_adj, event_date order by event_timestamp_utc desc) as rk_last
      from {{ ref('ga_events_page_screen_views') }}
      where page_screen is not null 
      and event_date = date'2024-12-22'
      {% if is_incremental() %}
            and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
      {% else %}
            and event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
      {% endif %}
     )
group by 1,2 
)
select 
    cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
    , a.event_date
    , a.session_id_adj
    , page_screen_view_array
    , session_landing_page
    , session_exit_page

from pageflow a
left join landing_page b
on a.session_id_adj = b.session_id_adj
and a.event_date = b.event_date