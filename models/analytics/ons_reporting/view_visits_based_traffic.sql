{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level6","once"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %} -- the earliest, this can be set to the min event_date from dt_attribution_events_clean + 7 days
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}




-- get customer dimensions from backend data
with dim_customer as (
select ga_customer_id
     , hyb_customer_id
     , max(customer_gender) as customer_gender
	, max(customer_subchannel_mapped) as customer_registration_channel
from {{ source('dat_core', 'dim_customer') }}
group by 1,2
)



-- get first order timestamp per customer
, first_cohort as (
select ga_customer_id
     , cast( at_timezone( with_timezone( min(cohort_timestamp), 'Europe/Berlin'), 'UTC') as timestamp (6)) as cohort_timestamp_utc
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
group by 1
)


-- pull extrapolation data
, extrapolation_data as (
select login_date
	 , customer_country_code
	 , share_tracked
from {{ ref("dt_extrapolation_factor_daily_country") }}
where login_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

, attribution_events as (
select a.event_date
     , a.session_id
     , a.user_id
     , a.application_environment
     , a.application_country
     --
     , cust.customer_gender
	, cust.customer_registration_channel
     -- take tracking value if it exists and if not, take backend value
	, coalesce(user_club, 'na') as customer_club
	-- identify the buyer type based on the first cohort timestamp
	, case when a.event_timestamp_utc > fc.cohort_timestamp_utc then 'buyer' else 'non_buyer' end as customer_type
     --
     , a.event_traffic_campaign
     , a.event_traffic_source 
     , a.event_traffic_medium
     , a.event_traffic_content
     --
     /*
     , a.event_traffic_campaign_attributed
     , a.event_traffic_source_attributed
     , a.event_traffic_medium_attributed
     , a.event_traffic_content_attributed
     */
     , case when (days_since_previous_nondirect <=6) then a.event_traffic_campaign_attributed else a.event_traffic_campaign end as  event_traffic_campaign_attributed 
     , case when (days_since_previous_nondirect <=6) then a.event_traffic_source_attributed else a.event_traffic_source end as event_traffic_source_attributed
     , case when (days_since_previous_nondirect <=6) then a.event_traffic_medium_attributed else a.event_traffic_medium end as event_traffic_medium_attributed
     , case when (days_since_previous_nondirect <=6) then a.event_traffic_content_attributed else a.event_traffic_content end as event_traffic_content_attributed
     --
     , count(*) as visit_events
     , sum(case when a.user_id is not null and a.session_id is not null then 1 else 0 end) as visits_loggedin_events
     --
from {{ ref('dt_attribution_events_final') }} a
left join dim_customer cust   on a.user_id = cust.ga_customer_id
left join first_cohort fc	on a.user_id = fc.ga_customer_id
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , trim(concat(coalesce(lower(trim(event_traffic_source)),''),'-',coalesce(lower(event_traffic_medium),''),'-',coalesce(lower(trim(event_traffic_campaign)),'') )) as fcms_id
     , traffic_parameter_type
     , event_date
     , application_environment 
     , application_country
     , customer_gender
     , customer_registration_channel
     , customer_club
     , customer_type
     , event_traffic_campaign
     , event_traffic_source 
     , event_traffic_medium
     , event_traffic_content
     --
     -- split the content parameter to it's individual parameters
	 , split_part(event_traffic_content,':',1) as content_content
	 , split_part(event_traffic_content,':',2) as content_section
	 , split_part(event_traffic_content,':',3) as content_element
	 , case when regexp_like(split_part(event_traffic_content,':',3), '(?i)^e-\d.+banner') then 'e-banner'
	 	   else regexp_replace(split_part(event_traffic_content,':',3),'\d+_|\d_|_\d+|_\d|\d+|\d','')
	   end as content_element_grouped
	 , cast(regexp_extract(split_part(event_traffic_content,':',3),'\d+|\d') as integer) as content_element_index
	 , split_part(event_traffic_content,':',4) as content_gender
	 , regexp_extract(split_part(event_traffic_content,':',5),'p-\d+|p-\d') as content_position -- the regex extract is to account for some known typos such as trailing '/'
     --
     , cast(visit_events as integer) as visit_events
     , cast(visits_loggedin_events as integer) as visits_loggedin_events
     , cast(visit_events_extrapolated as integer) as visit_events_extrapolated
     , cast(visits_loggedin_events_extrapolated as integer) as visits_loggedin_events_extrapolated
from (
      select 'raw' as traffic_parameter_type
           , event_date
           , application_environment 
           , application_country
           , customer_gender
           , customer_registration_channel
           , customer_club
           , customer_type
           , event_traffic_campaign
           , event_traffic_source 
           , event_traffic_medium
           , event_traffic_content
           , sum(visit_events) as visit_events
           , sum(visits_loggedin_events) as visits_loggedin_events
           , sum(case when coalesce(visit_events,0) =0 or coalesce(ex.share_tracked,0) = 0 then visit_events
                      else cast(( coalesce(visit_events,0) / coalesce(ex.share_tracked,0) ) as integer)
                 end)  as visit_events_extrapolated
           , sum(case when coalesce(visits_loggedin_events,0) =0 or coalesce(ex.share_tracked,0) = 0 then visits_loggedin_events
                      else cast(( coalesce(visits_loggedin_events,0) =0 / coalesce(ex.share_tracked,0) ) as integer)
                 end) as visits_loggedin_events_extrapolated
      from attribution_events a
      left join extrapolation_data ex on a.event_date = ex.login_date
      and a.application_country = ex.customer_country_code
      group by 1,2,3,4,5,6,7,8,9,10,11,12
      
      union all
      
      select 'attributed' as traffic_parameter_type
           , event_date
           , application_environment 
           , application_country
           , customer_gender
           , customer_registration_channel
           , customer_club
           , customer_type
           , event_traffic_campaign_attributed as event_traffic_campaign
           , event_traffic_source_attributed as event_traffic_source
           , event_traffic_medium_attributed as event_traffic_medium
           , event_traffic_content_attributed as event_traffic_content
           , sum(visit_events) as visit_events
           , sum(visits_loggedin_events) as visits_loggedin_events
           , sum(case when coalesce(visit_events,0) =0 or coalesce(ex.share_tracked,0) = 0 then visit_events
                      else cast(( coalesce(visit_events,0) / coalesce(ex.share_tracked,0) ) as integer)
                 end)  as visit_events_extrapolated
           , sum(case when coalesce(visits_loggedin_events,0) =0 or coalesce(ex.share_tracked,0) = 0 then visits_loggedin_events
                      else cast(( coalesce(visits_loggedin_events,0) =0 / coalesce(ex.share_tracked,0) ) as integer)
                 end) as visits_loggedin_events_extrapolated
      from attribution_events a
      left join extrapolation_data ex on a.event_date = ex.login_date
      and a.application_country = ex.customer_country_code
      group by 1,2,3,4,5,6,7,8,9,10,11,12
     )



