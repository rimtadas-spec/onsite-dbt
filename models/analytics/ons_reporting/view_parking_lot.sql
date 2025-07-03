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


WITH 
dim_ga_session as (
select 
event_date
, start_timestamp_utc
, user_id
, session_id
, application_country
, application_environment
, device_category
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7
)
,page_sequence AS (
  SELECT 
      event_date
      , session_id
      , event_timestamp_utc
      , page_screen
      , event_name
      , element
      , LAG(page_screen) OVER (PARTITION BY session_id ORDER BY event_timestamp_utc) AS prev_page_screen
  FROM{{ ref('ga_events') }}
  WHERE event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

SELECT 
    max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
    , a.event_date
    , case when application_environment in ('app_ipad', 'app_iphone') then 'app_ios'
           when application_environment like '%android%' then application_environment
           when application_environment like '%web%' then application_environment 
            else 'undefined' end as application_environment
    , COUNT(CASE 
        WHEN page_screen in ('/reactivate_account.htm' , 'reactivate account' )
        THEN a.session_id 
        ELSE NULL 
    END) AS view_reactivate_account,

    COUNT(CASE 
        WHEN (page_screen in ('/entrance/index.htm','reactivation requested') or page_screen LIKE '/acquisition%') 
          AND prev_page_screen in ('/reactivate_account.htm', 'reactivate account') 
        THEN a.session_id 
        ELSE NULL 
    END) AS view_reactivate_request,  -- Only count if previous page was reactivation

    COUNT(CASE 
        WHEN event_name = 'click_element' 
          AND element in ('reactivation button' ,'reactivation_request_click') 
        THEN a.session_id 
        ELSE NULL 
    END) AS click_reactivation,

    COUNT(CASE 
        WHEN event_name = 'click_element' 
          AND element LIKE '%reactivation_contact_us_click' 
        THEN a.session_id 
        ELSE NULL 
    END) AS click_contact  -- Only on first screen

FROM page_sequence a
left join
dim_ga_session b
on a.event_date = b.event_date
and a.session_id = b.session_id
GROUP BY 2,3
