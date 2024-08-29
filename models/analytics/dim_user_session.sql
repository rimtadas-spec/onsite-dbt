{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["ga4","starburst", "level1"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}



select distinct
	   a.session_id_adj as session_id
     -- user id
	 , max(a.user_id) as user_id
     -- date and timestamps
	 , min(a.event_date) as event_date
     , min(a.start_timestamp) as start_timestamp
     , max(a.last_timestamp) as last_timestamp
     -- application dimensions
     , max(case when a.applicationCountry is null or regexp_like(a.applicationCountry,'(?i)undefined') then 'undefined' else upper(a.applicationCountry) end) as application_country
     , max(case when a.applicationLanguage is null or regexp_like(a.applicationLanguage,'(?i)undefined') then 'undefined' else upper(a.applicationLanguage) end) as application_language
     , max(lower(a.applicationEnvironment)) as application_environment
     , max(a.applicationVersion) as application_version
     , try(cast(split_part( max(a.applicationVersion), '.' , 1) as bigint)) as application_version_major
     , cast(split_part( max(a.applicationVersion), '.' , 2) as bigint) as application_version_minor
     , cast(split_part( max(a.applicationVersion), '.' , 3) as bigint) as application_version_patch
     -- user dimensions
     , max(lower(a.userClub)) as user_club
     , max(lower(a.userRegistrationChannel)) as user_registration_channel
     , max(lower(a.userRegistrationSource_acquisition)) as user_registration_source_acquisition
     , try(cast(max(a.userDaysSinceRegistration) as bigint)) as user_days_since_registration
     -- device dimensions
     , max(a.device_category) as device_category
     , max(lower(a.device_language)) as device_language
     -- browser dimensions
     , max(a.browser) as browser
     , max(a.browser_version) as browser_version
     -- utm dimensions
     , max(lower(a.first_traffic_source)) as traffic_source
     , max(lower(a.first_traffic_medium)) as traffic_medium
     , max(lower(a.first_traffic_campaign)) as traffic_campaign
     -- utm dimensions attributed
     , max(lower(coalesce(tr.traffic_source_attributed, a.first_traffic_source))) as traffic_source_attributed
     , max(lower(coalesce(tr.traffic_campaign_attributed, a.first_traffic_campaign))) as traffic_campaign_attributed
     , max(lower(coalesce(tr.traffic_medium_attributed, a.first_traffic_medium))) as traffic_medium_attributed
     -- page/screen navigation - ignoring the filter and the sort screens
     , array_join(array_agg(case when views.page_screen_cleaned not in ('filter', 'sort') then views.page_screen_cleaned end order by a.start_timestamp), '|' ) as page_screen_navigation
from {{ source('ga4', 'ga4_sessions_dim') }} a
left join {{ source('ga4', 'ga4_sessions_traffic_attribution') }} tr on a.event_date = tr.event_date and a.session_id = tr.session_id and a.user_id = tr.user_id
left join {{ source('ga4', 'ga4_screen_page_views') }} views         on a.event_date = views.event_date and a.session_id = views.session_id
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
and length(a.user_id) > 0
group by 1