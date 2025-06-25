{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level6","once"],
    )
}}

--- TALK TO NATALIA BEFORE FINALISING THE TABLE
     -- DO WE NEED THE USER-LEVEL DIMENSIONS? WHAT WHEN NO USER_ID?
     -- DO WE NEED THE ATTRIBUTED DIMENSIONS? WHAT WHEN NO USER_ID?

-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %} -- the earliest, this can be set to the min event_date from dt_attribution_events_clean + 7 days
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



-- get session dimension data
with dim_ga_sessions as (
select event_date
     , session_id
     , max(application_country) as application_country
     , max(case when user_club = 'status_group_basic' then 'basic'
	 		 when user_club = 'status_group_10' then 'silver'
	 		 when user_club = 'status_group_20' then 'gold'
	 		 when user_club = 'status_group_30' then 'diamond'
	 		 else null
	   	  end) as user_club
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)

z
-- get customer dimensions from backend data
, dim_customer as (
select ga_customer_id
     , max(customer_gender) as customer_gender
	, max(customer_subchannel_mapped) as customer_registration_channel
from {{ source('dat_core', 'dim_customer') }}
group by 1
)


-- get customer vip status 
, vip_status as (
select *
from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} 
where report_date between date( {{ start_date }} ) and date( {{ end_date }} )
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


-- , attribution_events as (
select a.event_date
     , a.session_id
     , a.user_id
     , a.application_environment
     , dim.application_country
     --
     , cust.customer_gender
	, cust.customer_registration_channel
     -- take tracking value if it exists and if not, take backend value
	-- , coalesce(dim.user_club, club.status_group) as customer_club
	-- identify the buyer type based on the first cohort timestamp
	, case when a.event_timestamp_utc > fc.cohort_timestamp_utc then 'buyer' else 'non_buyer' end as customer_type
     --
     , a.event_traffic_campaign
     , a.event_traffic_source 
     , a.event_traffic_medium
     , a.event_traffic_content
     --
     , a.event_traffic_campaign_attributed
     , a.event_traffic_source_attributed
     , a.event_traffic_medium_attributed
     , a.event_traffic_content_attributed
     --
     -- , count(*) as count_events
     -- , count(case when user_id is not null then event_timestamp_utc end) as count_events_loggedin
     --
from {{ ref('dt_attribution_events_final') }} a
left join dim_ga_sessions dim on a.event_date = dim.event_date and a.session_id = dim.session_id
left join dim_customer cust   on a.user_id = cust.ga_customer_id
-- left join vip_status club 	on a.event_date = club.report_date and o.hyb_customer_id = club.webshop_customer_id
left join first_cohort fc	on a.user_id = fc.ga_customer_id
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
/*)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , *
from (
select 'raw' as traffic_parameter_type
     , event_date
     , application_environment 
     , application_country
     , event_traffic_campaign
     , event_traffic_source 
     , event_traffic_medium
     , event_traffic_content
     , count(*) as count_events
     , count(case when user_id is not null then event_timestamp_utc end) as count_events_loggedin
from attribution_events
group by 1,2,3,4,5,6,7,8

union all

select 'attributed' as traffic_parameter_type
     , event_date
     , application_environment 
     , application_country
     , event_traffic_campaign_attributed as event_traffic_campaign
     , event_traffic_source_attributed as event_traffic_source
     , event_traffic_medium_attributed as event_traffic_medium
     , event_traffic_content_attributed as event_traffic_content
     , count(*) as count_events
     , count(case when user_id is not null then event_timestamp_utc end) as count_events_loggedin
from attribution_events
group by 1,2,3,4,5,6,7,8
)
*/