
{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2","once"],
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
    select event_date
    , session_id
    , user_id
    from {{ ref('dim_ga_sessions') }}
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    and (application_environment) like '%web%'
    group by 1,2,3
)
,
 total_users as (
    select event_date
    , count(distinct user_id) as total_users
    from dim_ga_session
    group by 1
)
, chatbot_events as (
select 
  a.event_date
  , count(distinct case when event_name = 'click_element' then a.user_id else null end) as count_users_w_open_chatbot
  , count(distinct case when event_name = 'view_element'  then a.user_id else null end) as count_users_w_view_chatbot
  , count(distinct case when  event_name = 'close_element'  then a.user_id else null end) as count_users_w_close_chatbot
  , count(case when  event_name = 'click_element'  then event_timestamp_utc else null end) as count_open_chatbot_events
  , count(case when  event_name = 'view_element'  then event_timestamp_utc else null end) as count_view_chatbot_events
  , count(case when  event_name = 'close_element'  then event_timestamp_utc else null end) as count_close_chatbot_events
FROM {{ ref('ga_events') }} a
inner join dim_ga_session b
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name in ('click_element', 'view_element', 'close_element')
and element ='chatbot'
group by 1
)
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, a.event_date
, total_users
, count_users_w_open_chatbot
, count_users_w_view_chatbot
, count_users_w_close_chatbot
, count_open_chatbot_events
, count_view_chatbot_events
, count_close_chatbot_events

from total_users a
left join
chatbot_events b
on a.event_date = b.event_date