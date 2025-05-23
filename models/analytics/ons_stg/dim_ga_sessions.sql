{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level0","once"],
    )
}}



-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



select data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , event_date
     , user_id
     , user_pseudo_id
     , session_id
     , session_id_adj
     --
     , cast(start_timestamp at time zone 'Europe/Berlin' as timestamp(6)) as start_timestamp_local
     , cast(last_timestamp at time zone 'Europe/Berlin' as timestamp(6)) as last_timestamp_local
     --
	 , cast(start_timestamp at time zone 'UTC' as timestamp(6)) as start_timestamp_utc
	 , cast(last_timestamp at time zone 'UTC' as timestamp(6)) as last_timestamp_utc
     --
     , application_country
     , application_environment
     , application_version
     , cast(application_version_major as bigint) as application_version_major
     , application_version_minor
     , application_version_patch
     , device_category
     , device_language
     , browser
     , browser_version
     , geo_country
     , geo_city
     , geo_region
     , application_language
     , user_registration_channel
     , user_registration_date
     , user_days_since_registration
     , user_registration_source
     , user_registration_source_acquisition
     , user_newsletter_status
     , user_special_mailing_status
     , user_newsletter_gender
     , user_club
     , is_overlapping_session
     --
     , case when first_traffic_source in ('(not set)','','(none)') then null else first_traffic_source end as first_traffic_source
     , case when first_traffic_medium in ('(not set)','','(none)') then null else first_traffic_medium end as first_traffic_medium
     , regexp_replace(first_traffic_campaign,'(?i)%(25)*3a', ':') as first_traffic_campaign
     --
     , case when last_traffic_source in ('(not set)','','(none)') then null else last_traffic_source end as last_traffic_source
     , case when last_traffic_medium in ('(not set)','','(none)') then null else last_traffic_medium end as last_traffic_medium
     , regexp_replace(last_traffic_campaign,'(?i)%(25)*3a', ':') as last_traffic_campaign
     --
     , case when session_traffic_source in ('(not set)','','(none)') then null else session_traffic_source end as session_traffic_source
     , case when session_traffic_medium in ('(not set)','','(none)') then null else session_traffic_medium end as session_traffic_medium
     , regexp_replace(session_traffic_campaign,'(?i)%(25)*3a', ':') as session_traffic_campaign
     --
     , case when manual_traffic_source in ('(not set)','','(none)') then null else manual_traffic_source end as manual_traffic_source
     , case when manual_traffic_medium in ('(not set)','','(none)') then null else manual_traffic_medium end as manual_traffic_medium
     , regexp_replace(manual_traffic_campaign,'(?i)%(25)*3a', ':') as manual_traffic_campaign
     --
     , case when registration_traffic_source in ('(not set)','','(none)') then null else registration_traffic_source end as registration_traffic_source
     , case when registration_traffic_medium in ('(not set)','','(none)') then null else registration_traffic_medium end as registration_traffic_medium
     , regexp_replace(registration_traffic_campaign,'(?i)%(25)*3a', ':') as registration_traffic_campaign
     --
     , operating_system
     , operating_system_version
     , operating_system_version_major
     , operating_system_version_minor
     , operating_system_version_patch
     , cast(null as varchar) as user_abtest_groups_legacy -- this is the legacy abtest group dimension (userABTestGroups) - no data in the table since 16.09.2024
     --
     -- fix know typos in the content parameter - the macro 'transform_traffic_content' is defined in /macros/transform_traffic_content.sql
        -- first_traffic_content
     , concat(
             {{ transform_traffic_content( "split_part(first_traffic_content,':',1)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(first_traffic_content,':',2)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(first_traffic_content,':',3)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(first_traffic_content,':',4)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(first_traffic_content,':',5)" ) }}
            ) as first_traffic_content
        -- last_traffic_content
     , concat(
             {{ transform_traffic_content( "split_part(last_traffic_content,':',1)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(last_traffic_content,':',2)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(last_traffic_content,':',3)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(last_traffic_content,':',4)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(last_traffic_content,':',5)" ) }}
            ) as last_traffic_content
        -- session_traffic_content
     , concat(
             {{ transform_traffic_content( "split_part(session_traffic_content,':',1)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(session_traffic_content,':',2)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(session_traffic_content,':',3)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(session_traffic_content,':',4)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(session_traffic_content,':',5)" ) }}
            ) as session_traffic_content
        -- manual_traffic_content
     , concat(
             {{ transform_traffic_content( "split_part(manual_traffic_content,':',1)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(manual_traffic_content,':',2)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(manual_traffic_content,':',3)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(manual_traffic_content,':',4)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(manual_traffic_content,':',5)" ) }}
            ) as manual_traffic_content
        -- registration_traffic_content
     , concat(
             {{ transform_traffic_content( "split_part(registration_traffic_content,':',1)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(registration_traffic_content,':',2)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(registration_traffic_content,':',3)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(registration_traffic_content,':',4)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(registration_traffic_content,':',5)" ) }}
            ) as registration_traffic_content
     --
from {{ source('ga_daily_raw', 'dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )