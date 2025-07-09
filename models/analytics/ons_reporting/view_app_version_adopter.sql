
{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1","many"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


with
new_account as (
select ga_customer_id
     , cast ( at_timezone ( with_timezone (customer_registration_initiation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_registration_initiation_timestamp_utc
from {{ source('dat_core', 'dim_customer') }}
where ga_customer_id is not null
group by 1,2
) 
,
dim_ga_session as (
    select event_date
    , session_id
    , user_id
    , application_environment
    , cast(application_version_major as int) as application_version_major
    , cast(application_version_minor as int) as application_version_minor
    , cast(application_version_patch as int) as application_version_patch
    from {{ ref('dim_ga_sessions') }}
    where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
    and (application_environment) like '%app%'
    group by 1,2,3,4,5,6,7
)
,
segments as (
    select 
        event_date
        , count(distinct case 
            when application_environment like 'app_ip%' and (
                application_version_major < 6 or
                (application_version_major = 6 and application_version_minor < 163) or
                (application_version_major = 6 and application_version_minor = 163 and application_version_patch <= 0)
            ) then a.user_id else null end
        ) as legacy_adopters_ios
        , count(distinct case 
            when application_environment like 'app_a%' and (
                application_version_major < 6 or
                (application_version_major = 6 and application_version_minor < 163) or
                (application_version_major = 6 and application_version_minor = 163 and application_version_patch <= 0)
            ) then a.user_id else null end
        ) as legacy_adopters_android
        , count(distinct case 
            when application_environment like 'app_ip%' and (
                (application_version_major = 6 and application_version_minor >= 164) or
                (application_version_major > 6 and application_version_major < 7) or
                (application_version_major = 7 and application_version_minor < 39) or
                (application_version_major = 7 and application_version_minor = 39 and application_version_patch <= 0)
            ) then a.user_id else null end
        ) as lazy_adopters_ios
        , count(distinct case 
            when application_environment like 'app_a%' and (
                (application_version_major = 6 and application_version_minor >= 164) or
                (application_version_major > 6 and application_version_major < 7) or
                (application_version_major = 7 and application_version_minor < 39) or
                (application_version_major = 7 and application_version_minor = 39 and application_version_patch <= 0)
            ) then a.user_id else null end
        ) as lazy_adopters_android
        , count(distinct case 
            when application_environment like 'app_ip%' and (
                (application_version_major = 7 and application_version_minor >= 40) 
                and date(customer_registration_initiation_timestamp_utc) <= date '2024-05-13') 
            then a.user_id else null end
        ) as early_adopters_ios
        , count(distinct case 
            when application_environment like 'app_a%' and (
                (application_version_major = 7 and application_version_minor >= 40) 
                and date(customer_registration_initiation_timestamp_utc) <= date '2024-05-09') 
            then a.user_id else null end
        ) as early_adopters_android
        , count(distinct case 
            when application_environment like 'app_ip%' 
            then a.user_id else null end
        ) as ios_user
        , count(distinct case 
            when application_environment like 'app_a%' 
            then a.user_id else null end
        ) as android_user
    from dim_ga_session a
    join new_account b
    on a.user_id = b.ga_customer_id
    group by event_date
)

select 
    cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
    , event_date
   -- , concat(cast(round(legacy_adopters_ios * 100.0 / nullif(ios_user, 0), 2) as varchar), '%') as legacy_adopters_ios_share
   -- , concat(cast(round(lazy_adopters_ios * 100.0 / nullif(ios_user, 0), 2) as varchar), '%') as lazy_adopters_ios_share
   -- , concat(cast(round(legacy_adopters_android * 100.0 / nullif(android_user, 0), 2) as varchar), '%') as legacy_adopters_android_share
   -- , concat(cast(round(lazy_adopters_android * 100.0 / nullif(android_user, 0), 2) as varchar), '%') as lazy_adopters_android_share
    , lazy_adopters_android
    , legacy_adopters_android
    , legacy_adopters_ios
    , lazy_adopters_ios
    , ios_user
    , android_user
    , early_adopters_ios
    , early_adopters_android
from segments