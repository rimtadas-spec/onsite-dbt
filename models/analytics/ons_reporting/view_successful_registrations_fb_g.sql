{{
    config(
      unique_key='registration_date',
      properties={"partitioning": "ARRAY['registration_date']"},
      tags=["starburst", "level2"],
    )
}}


with registrations as (
select event_date
, lower(SPLIT_PART(REGEXP_EXTRACT(page_full, '(?i)[&?]utm_source=([^&]+)'), '=', 2))  as registration_traffic_source
, lower(SPLIT_PART(REGEXP_EXTRACT(page_full, '(?i)[&?]utm_medium=([^&]+)'), '=', 2)) as registration_traffic_medium
, SPLIT_PART(REGEXP_EXTRACT(page_full, '(?i)[&?]utm_campaign=([^&]+)'), '=', 2) as registration_traffic_campaign
, SPLIT_PART(REGEXP_EXTRACT(page_full, '(?i)[&?]utm_content=([^&]+)'), '=', 2) AS registration_traffic_content
, SPLIT_PART(REGEXP_EXTRACT(page_full, '(?i)[&?]site_source_name=([^&]+)'), '=', 2) as registration_meta_platform --site_source_name
, page_full as registration_url
, session_id

from {{ ref('ga_events') }}
{% if is_incremental() %}
    where event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    where event_date BETWEEN DATE('2025-01-01') AND {{var("end_dt_1")}}
{% endif %}
and event_name = 'successful_user_registration'
and lower(SPLIT_PART(REGEXP_EXTRACT(page_full, '(?i)[&?]utm_source=([^&]+)'), '=', 2)) = 'fb_g'--only paid social
group by 1,2,3,4,5,6,7,8
)
--select count(*) from registrations--9577
--select * from registrations
, registration_dimensions as (
select 
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, a.event_date as registration_date
, UPPER(CASE 
        WHEN SUBSTRING(regexp_replace(a.registration_traffic_campaign,'(?i)%(25)*3a', ':'), 3, 1) = ':' THEN REGEXP_EXTRACT(regexp_replace(a.registration_traffic_campaign,'(?i)%(25)*3a', ':'), '^([a-zA-Z]{2})')
        ELSE NULL
    END) as registration_country
, case when a.registration_traffic_source in ('(not set)','','(none)') then null else a.registration_traffic_source end as registration_traffic_source
, case when a.registration_traffic_medium in ('(not set)','','(none)') then null else a.registration_traffic_medium end as registration_traffic_medium
, regexp_replace(a.registration_traffic_campaign,'(?i)%(25)*3a', ':') as registration_traffic_campaign
, a.registration_traffic_content
, registration_meta_platform
, application_country as ga4_registration_session_country
, operating_system as registration_operating_system
, registration_url
, count(distinct a.session_id) as registrations



from registrations a
left join
{{ ref('dim_ga_sessions') }} b
on a.event_date = b.event_date
and a.session_id = b.session_id
{% if is_incremental() %}
    and b.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and b.event_date BETWEEN DATE('2025-01-01') AND {{var("end_dt_1")}}
{% endif %}
group by 1,2,3,4,5,6,7,8,9,10,11
)
select * from registration_dimensions
