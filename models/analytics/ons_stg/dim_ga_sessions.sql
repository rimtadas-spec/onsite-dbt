{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level0","once"],
    )
}}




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
     , first_traffic_source
     , first_traffic_medium
     , first_traffic_campaign
     , last_traffic_source
     , last_traffic_medium
     , last_traffic_campaign
     , session_traffic_campaign
     , session_traffic_medium
     , session_traffic_source
     , manual_traffic_campaign
     , manual_traffic_medium
     , manual_traffic_source
     , registration_traffic_campaign
     , registration_traffic_medium
     , registration_traffic_source
     , operating_system
     , operating_system_version
     , operating_system_version_major
     , operating_system_version_minor
     , operating_system_version_patch
     , cast(null as varchar) as user_abtest_groups_legacy -- this is the legacy abtest group dimension (userABTestGroups) - no data in the table since 16.09.2024
     , first_traffic_content
     , last_traffic_content
     , session_traffic_content
     , manual_traffic_content
     , registration_traffic_content
from {{ source('ga_daily_raw', 'dim_ga_sessions') }}
where
--
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-13') and {{var("end_dt_1")}}
{% endif %}