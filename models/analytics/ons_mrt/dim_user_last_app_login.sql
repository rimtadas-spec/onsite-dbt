{{
    config(
      materialized='table',
      unique_key=['user_id'],
      tags=["starburst","level1","once"],
    )
}}


WITH last_update as (
    select max(date(last_app_login_timestamp_utc)) as start_dt
    from iceberg.ons_analytics_mrt.dim_user_last_app_login
)

, app_details AS (
    SELECT DISTINCT 
        user_id,
        start_timestamp_utc AS event_timestamp,
        session_id,
        application_Environment as applicationEnvironment,
        application_Version as applicationVersion
    FROM {{ ref('dim_ga_sessions') }}
    WHERE --EVENT_DATE between DATE '2025-01-01' and date'2025-01-12' 
    event_date between (select start_dt from last_update) and {{var("end_dt_1")}}
    AND LOWER(application_Environment) LIKE '%app%'

)
,
last_login AS (
    SELECT 
        user_id, 
        MAX(CAST(event_timestamp AS TIMESTAMP)) AS last_app_login_timestamp_utc
    FROM app_details
    where user_id is not null
    GROUP BY user_id
)
, latest_data as (
SELECT DISTINCT 
    a.*, 
    MAX(CASE WHEN LOWER(applicationVersion) LIKE 'noappversion' OR LOWER(applicationVersion) IS NULL THEN 'n/a' ELSE LOWER(applicationVersion) END) AS last_app_login_version,
    MAX(CASE WHEN LOWER(applicationEnvironment) LIKE 'app_nodevice' OR LOWER(applicationEnvironment) IS NULL THEN 'n/a' ELSE LOWER(applicationEnvironment) END) AS last_app_login_environment
FROM last_login a
LEFT JOIN app_details b
ON a.user_id = b.user_id
AND a.last_app_login_timestamp_utc = b.event_timestamp
GROUP BY a.user_id, a.last_app_login_timestamp_utc
)
select 
a.user_id
, case when b.last_app_login_timestamp_utc > a.last_app_login_timestamp_utc then b.last_app_login_timestamp_utc else a.last_app_login_timestamp_utc end as last_app_login_timestamp_utc
, case when b.last_app_login_version!=a.last_app_login_version then b.last_app_login_version else a.last_app_login_version end as last_app_login_version
, case when b.last_app_login_environment!= a.last_app_login_environment then b.last_app_login_environment else a.last_app_login_environment end as last_app_login_environment
, cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from
iceberg.ons_analytics_mrt.dim_user_last_app_login a
left join latest_data b
on a.user_id = b.user_id
where a.user_id is not null

union

select 
b.*
, cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from latest_data b
left join
iceberg.ons_analytics_mrt.dim_user_last_app_login a
on a.user_id = b.user_id
where a.user_id is null