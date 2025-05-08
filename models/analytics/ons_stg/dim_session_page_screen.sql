{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once"],
    )
}}

with page_screens as (
select session_id_adj
	 , session_id
	 , event_date
	 , event_timestamp_utc
	 , page_screen
     , page_screen = lag(page_screen) over (partition by session_id order by event_timestamp_utc asc) as same_as_previous
     , row_number() over (partition by session_id order by event_timestamp_utc asc) as rk
FROM {{ ref('ga_events') }}
where
{% if is_incremental() %}
    event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
and page_screen is not null
)
, final_page_screens as (

select session_id_adj
, session_id
, event_date
, event_timestamp_utc
, page_screen
from page_screens
where not same_as_previous or rk = 1
)

 , pageflow as (
SELECT 
      session_id_adj
    , event_date
    , array_join( array_agg(  (case
     when page_screen not in ('filter','sort') 
     then page_screen end) 
     order by event_timestamp_utc), '|') as page_navigation
FROM final_page_screens

GROUP BY session_id_adj, event_date
)

, landing_page as (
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
      from {{ ref('ga_events') }}
      where
      {% if is_incremental() %}
            event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
      {% else %}
            event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
      {% endif %}
      and page_screen is not null
     )
group by 1,2 
)

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.session_id_adj
     , a.page_navigation
     , b.session_landing_page
     , b.session_exit_page
from pageflow a
left join landing_page b
on a.session_id_adj = b.session_id_adj
and a.event_date = b.event_date