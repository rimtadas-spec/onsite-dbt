{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst", "level7","once","many"],
	  on_schema_change='append_new_columns',
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
{% set date_43    = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}



with new_customer as (
select ga_customer_id
     , cast(min(( cast ( at_timezone ( with_timezone (cohort_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))))as timestamp(6)) as cohort_timestamp_utc
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
--and is_webshop
group by 1
)
, cust_data as (
	select a.*, ga_customer_id
	from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
	left join
	 {{ source('dat_core', 'dim_customer') }} b
	on a.webshop_customer_id = b.hyb_customer_id
	and (report_date between date( {{ start_date }} ) and date( {{ end_date }}) or report_date = date( {{ date_43 }} ))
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
, traffic_attribution as (
select distinct 
       event_date
     , session_id
     , user_id
     , first_value(event_traffic_source_attributed_w_excl)   over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_source_attributed_w_excl
     , first_value(event_traffic_campaign_attributed_w_excl) over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_campaign_attributed_w_excl
     , first_value(event_traffic_medium_attributed_w_excl)   over (partition by event_date, session_id, user_id order by event_timestamp_utc asc) as traffic_medium_attributed_w_excl
     --
from {{ ref('dt_attribution_events_final') }}
where (event_date = date( {{ date_43 }} ) or  event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
--
and (days_since_previous_nondirect <=6 or days_since_previous_nondirect_or_excl <=6) -- we only use nondirect attributions if the last previous was up to 6 days before 
and user_id is not null
and session_id is not null
)

select distinct
       max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
	 , adj.session_id_adj
     -- user id
	 , max(adj.user_id) as user_id
     -- date and timestamps
	 , min(a.event_date) as event_date
     , min(adj.start_timestamp_utc) as start_timestamp_utc
     , max(adj.last_timestamp_utc) as last_timestamp_utc
     -- application dimensions
     , max(case when adj.application_country = 'undefined' then customer_country_code
                else adj.application_country end) as application_country
     , max(adj.application_language) as application_language
     , max(lower(adj.application_environment)) as application_environment
     , max(adj.application_version) as application_version
     , max(adj.application_version_major) as application_version_major
     , max(adj.application_version_minor) as application_version_minor
     , max(adj.application_version_patch) as application_version_patch
     -- user dimensions
     , max(case when cust_data.status_group is null then 'na'
                when cust_data.status_group!='nostatus' then cust_data.status_group
                else 'na' end) as user_club
     , max(lower(adj.user_registration_channel)) as user_registration_channel
     , max(lower(adj.user_registration_source_acquisition)) as user_registration_source_acquisition
     , try(cast(max(case when customer_registration_initiation_timestamp_utc is not null
                            then DATE_DIFF('day', customer_registration_initiation_timestamp_utc, adj.start_timestamp_utc)
                         when customer_registration_initiation_timestamp_utc is null and adj.user_days_since_registration != 'undefined'
                            then cast(adj.user_days_since_registration as bigint)
                         else null end) as bigint)) as user_days_since_registration
     -- device dimensions
     , max(lower(adj.device_category)) as device_category
     , max(lower(adj.device_language)) as device_language
     -- browser dimensions
     , max(lower(adj.browser)) as browser
     , max(adj.browser_version) as browser_version
     -- utm dimensions
     , max(lower(adj.first_traffic_source)) as traffic_source
     , max(lower(adj.first_traffic_medium)) as traffic_medium
     , max(lower(adj.first_traffic_campaign)) as traffic_campaign
     -- utm dimensions attributed
     , max(lower(coalesce(tr.traffic_source_attributed_w_excl, adj.first_traffic_source))) as traffic_source_attributed
     , max(lower(coalesce(tr.traffic_campaign_attributed_w_excl, adj.first_traffic_campaign))) as traffic_campaign_attributed
     , max(lower(coalesce(tr.traffic_medium_attributed_w_excl, adj.first_traffic_medium))) as traffic_medium_attributed
     -- page/screen navigation - ignoring the filter and the sort screens
     , max(page_navigation) as page_navigation
     , max(views.session_landing_page) as session_landing_page
     , max(session_exit_page) as session_exit_page
     , max(cohort_timestamp_utc) as cohort_timestamp_utc
     , max(customer_activation_timestamp_utc) as customer_activation_timestamp_utc
     , max(is_activated_account) as is_activated_account
     , max(customer_marketing_channel) as customer_marketing_channel
     , max(lower(adj.operating_system)) AS operating_system
     , max(lower(adj.operating_system_version)) AS operating_system_version
     , max(adj.operating_system_version_major) AS operating_system_version_major
     , max(adj.operating_system_version_minor) AS operating_system_version_minor
     , max(adj.operating_system_version_patch) AS operating_system_version_patch
     , max(customer_registration_initiation_timestamp_utc) as customer_registration_initiation_timestamp_utc
     , max(lower(adj.geo_country)) as geo_country
from {{ ref('dim_ga_sessions') }} a --"bigquery"."ga4"."ga4_sessions_dim" a 

left join {{ ref('dim_ga_sessions') }} adj 
on a.event_date = adj.event_date 
and a.session_id_adj = adj.session_id
and (adj.event_date = date( {{ date_43 }} ) or  adj.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
and (a.event_date = date( {{ date_43 }} ) or  a.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))

left join 
     traffic_attribution  tr --"bigquery"."ga4"."ga4_sessions_traffic_attribution"
on a.event_date = tr.event_date 
and a.session_id = tr.session_id 
and a.user_id = tr.user_id
and (tr.event_date = date( {{ date_43 }} ) or  tr.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))
    
-- page details
left join 
    {{ ref('dim_session_page_screen') }} views
on a.event_date = views.event_date 
and a.session_id_adj = views.session_id_adj
and (views.event_date = date( {{ date_43 }} ) or  views.event_date between date( {{ start_date }} ) and date( {{ end_date }} ))

-- user details
left join
 new_customer
on a.user_id = new_customer.ga_customer_id

left join 
 new_account
on a.user_id = new_account.ga_customer_id

left join 
 cust_data
on a.user_id = cust_data.ga_customer_id
and a.event_date =cust_data.report_date

where a.event_date = date( {{ date_43 }} ) 
or a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )

group by 2