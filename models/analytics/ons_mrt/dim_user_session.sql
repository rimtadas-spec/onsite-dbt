{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["ga4","starburst", "level7"],
	  on_schema_change='append_new_columns',
    )
}}



with new_customer as (
select ga_customer_id
     , cast(min(( cast ( at_timezone ( with_timezone (cohort_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))))as timestamp(6)) as cohort_timestamp_utc
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
and is_webshop
group by 1
)


, new_account as (
select ga_customer_id
     , customer_country_code
     , cast ( at_timezone ( with_timezone (customer_registration_initiation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_registration_initiation_timestamp_utc
     , cast ( at_timezone ( with_timezone (customer_activation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_activation_timestamp_utc
     , case when customer_vip_level = 'basic' then 'status_group_basic'
            when customer_vip_level = 'silver' then 'status_group_10'
            when customer_vip_level = 'gold' then 'status_group_20'
            when customer_vip_level = 'diamond' then 'status_group_30'
            else 'undefined' end as customer_vip_level
     , is_activated_account
     , case when customer_subchannel_mapped = 'viral' then 'viral'
            when customer_subchannel_mapped in ('influencer', 'podcast')  then 'influencer'
            when customer_subchannel_mapped in ('facebook', 'instagram', 'snapchat', 'tiktok', 'pinterest') then 'paid_social'
            when customer_subchannel_mapped in ('affiliate', 'newsletter', 'print', 'parcelinserts') then 'partnership'
            else 'other'
       end as customer_marketing_channel
from {{ source('dat_core', 'dim_customer') }}

where ga_customer_id is not null
group by 1,2,3,4,5,6,7
) 

select distinct
       max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
	 , a.session_id_adj
     -- user id
	 , max(a.user_id) as user_id
     -- date and timestamps
	 , min(a.event_date) as event_date
     , min(a.start_timestamp_utc) as start_timestamp_utc
     , max(a.last_timestamp_utc) as last_timestamp_utc
     -- application dimensions
     , max(case when application_country = 'undefined' then customer_country_code
                else application_country end) as application_country
     , max(application_language) as application_language
     , max(lower(a.application_environment)) as application_environment
     , max(a.application_version) as application_version
     , max(application_version_major) as application_version_major
     , max(application_version_minor) as application_version_minor
     , max(application_version_patch) as application_version_patch
     -- user dimensions
     , max(lower(case when a.user_club is null or a.user_club = 'undefined' then 'undefined'
                when a.user_club is not null then a.user_club
                else new_account.customer_vip_level end)) as user_club
     , max(lower(a.user_registration_channel)) as user_registration_channel
     , max(lower(a.user_registration_source_acquisition)) as user_registration_source_acquisition
     , try(cast(max(case when customer_registration_initiation_timestamp_utc is not null
                            then DATE_DIFF('day', customer_registration_initiation_timestamp_utc, start_timestamp_utc)
                         when customer_registration_initiation_timestamp_utc is null and user_days_since_registration != 'undefined'
                            then cast(user_days_since_registration as bigint)
                         else null end) as bigint)) as user_days_since_registration
     -- device dimensions
     , max(lower(a.device_category)) as device_category
     , max(lower(a.device_language)) as device_language
     -- browser dimensions
     , max(lower(a.browser)) as browser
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
     , max(page_navigation) as page_navigation
     , max(views.session_landing_page) as session_landing_page
     , max(session_exit_page) as session_exit_page
     , max(cohort_timestamp_utc) as cohort_timestamp_utc
     , max(customer_activation_timestamp_utc) as customer_activation_timestamp_utc
     , max(is_activated_account) as is_activated_account
     , max(customer_marketing_channel) as customer_marketing_channel
     , max(lower(operating_system)) AS operating_system
     , max(lower(operating_system_version)) AS operating_system_version
     , max(operating_system_version_major) AS operating_system_version_major
     , max(operating_system_version_minor) AS operating_system_version_minor
     , max(operating_system_version_patch) AS operating_system_version_patch
     , max(customer_registration_initiation_timestamp_utc) as customer_registration_initiation_timestamp_utc
     , max(lower(geo_country)) as geo_country
from {{ ref('dim_ga_sessions') }} a --"bigquery"."ga4"."ga4_sessions_dim" a 
--
left join 
     {{ ref('dt_ga_sessions_traffic_attribution') }}  tr --"bigquery"."ga4"."ga4_sessions_traffic_attribution"
on a.event_date = tr.event_date 
and a.session_id = tr.session_id 
and a.user_id = tr.user_id
-- adapt the date period depending on whether the load is incremental or not

    {% if is_incremental() %}
        and tr.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
    {% else %}
        and tr.event_date between date('2024-08-01') and {{var("end_dt_1")}}
    {% endif %}
    
-- page details
left join 
    {{ ref('dim_session_page_screen') }} views
on a.event_date = views.event_date 
and a.session_id_adj = views.session_id_adj
-- adapt the date period depending on whether the load is incremental or not

    {% if is_incremental() %}
        and views.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
    {% else %}
        and views.event_date between date('2024-08-01') and {{var("end_dt_1")}}
    {% endif %}

-- user details
left join
 new_customer
on a.user_id = new_customer.ga_customer_id

left join 
 new_account
on a.user_id = new_account.ga_customer_id
where
    -- adapt the date period depending on whether the load is incremental or not

    {% if is_incremental() %}
        a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
    {% else %}
        a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
    {% endif %}
  
group by 2