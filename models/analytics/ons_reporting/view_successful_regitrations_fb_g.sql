{{
    config(
      unique_key='registration_date',
      properties={"partitioning": "ARRAY['registration_date']"},
      tags=["starburst", "level2"],
    )
}}

-- setup date variables
{% if is_incremental() %}

    {% set start_date = var("start_dt_2") %}
    {% set end_date = var("end_dt_1") %}

{% else %}

    {% set start_date = "'2025-01-01'" %}
    {% set end_date = var("end_dt_1") %}

{% endif %}
/*
-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -7 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
*/
WITH (partitioning = ARRAY['registration_date']) AS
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
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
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
and b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11
)
select * from registration_dimensions
--select sum(registrations) from registration_dimensions--9577
select ga4_registration_session_country, sum(registrations)
from registration_dimensions
group by 1
order by 2 desc
/*
PL	2397
IT	1951
FR	998
RO	893
DE	741
NL	458
BG	332
CH	306
BE	239
AT	230
GR	178
SE	156
CZ	141
HR	123
SI	121
SK	89
LV	70
LT	67
CY	39
EE	32
LU	16
*/