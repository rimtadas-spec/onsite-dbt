{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2","many"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


with 
dim_ga_session as (
select 
event_date
, session_id
, application_country
, device_category
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4
)
, 
page_view_events as (
select * from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name ='page_view'
)
select 
max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
, a.event_date
, regexp_replace(a.page_screen,'\.htm', '') as page_screen
, regexp_extract(regexp_replace(a.page_screen,'\.htm', ''), '/([^/]+)$', 1) as page_screen_details
, split(regexp_replace(a.page_screen,'\.htm', ''), '/')[2] as page_screen_grouped
, a.page_load
, b.application_country
, b.device_category
, count(*) as count_page_views
from page_view_events a 
left join dim_ga_session b
on a.event_date = b.event_date
and a.session_id = b.session_id
where 
a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 2,3,4,5,6,7,8
