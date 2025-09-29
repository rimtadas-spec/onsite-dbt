{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","many"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



with new_account as (
select ga_customer_id
     , hyb_customer_id
     , customer_country_code
     , cast ( at_timezone ( with_timezone (customer_registration_initiation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_registration_initiation_timestamp_utc
     , case when customer_subchannel_mapped = 'viral' then 'viral'
            when customer_subchannel_mapped in ('facebook') then 'facebook'
            else 'other'
       end as customer_marketing_channel
from {{ source('dat_core', 'dim_customer') }}
where ga_customer_id is not null
group by 1,2,3,4,5
) 
, cust_data as (
	select a.*, ga_customer_id
	from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
	left join
	 {{ source('dat_core', 'dim_customer') }} b
	on a.webshop_customer_id = b.hyb_customer_id
	and report_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
)
, dim_ga_session as (
select 
event_date
, start_timestamp_utc
, user_id
, session_id
, application_country
, application_environment
, device_category
, user_club
, user_days_since_registration
, user_registration_channel
, user_registration_source
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11
)

select max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
, a.event_date
, a.event_name
, case 
  when a.search_results = '0' then '0 results'
  when try_cast(a.search_results as int) between 1 and 10 then '1 to 10 results'
  when try_cast(a.search_results as int) between 11 and 50 then '11 to 50 results'
  when try_cast(a.search_results as int) between 51 and 100 then '51 to 100 results'
  when try_cast(a.search_results as int) between 101 and 1000 then '101 to 1000 results'
  when try_cast(a.search_results as int) >1000 then 'more than 1000 results'
  else a.search_results
end as search_results
, a.search_source
, a.search_term
, b.application_country
, b.device_category
, b.application_environment
, coalesce(case when club.status_group is null then 'na'
                when club.status_group!='nostatus' then club.status_group
                else 'na' end, 'na') as user_club
, case 
    when (try(cast(case when customer_registration_initiation_timestamp_utc is not null
    then DATE_DIFF('day', customer_registration_initiation_timestamp_utc, b.start_timestamp_utc)
    when customer_registration_initiation_timestamp_utc is null and b.user_days_since_registration != 'undefined'
                            then cast(b.user_days_since_registration as bigint)
                         else null end as bigint))) is null then 'e) n/a'
    when (try(cast(case when customer_registration_initiation_timestamp_utc is not null
    then DATE_DIFF('day', customer_registration_initiation_timestamp_utc, b.start_timestamp_utc)
    when customer_registration_initiation_timestamp_utc is null and b.user_days_since_registration != 'undefined'
                            then cast(b.user_days_since_registration as bigint)
                         else null end as bigint))) <= 7 then 'a) 0-7'
    when (try(cast(case when customer_registration_initiation_timestamp_utc is not null
    then DATE_DIFF('day', customer_registration_initiation_timestamp_utc, b.start_timestamp_utc)
    when customer_registration_initiation_timestamp_utc is null and b.user_days_since_registration != 'undefined'
                            then cast(b.user_days_since_registration as bigint)
                         else null end as bigint)))<= 30 then 'b) 8-30'
    when (try(cast(case when customer_registration_initiation_timestamp_utc is not null
    then DATE_DIFF('day', customer_registration_initiation_timestamp_utc, b.start_timestamp_utc)
    when customer_registration_initiation_timestamp_utc is null and b.user_days_since_registration != 'undefined'
                            then cast(b.user_days_since_registration as bigint)
                         else null end as bigint)))<= 180 then 'c) 31-180'
    when (try(cast(case when customer_registration_initiation_timestamp_utc is not null
    then DATE_DIFF('day', customer_registration_initiation_timestamp_utc,b.start_timestamp_utc)
    when customer_registration_initiation_timestamp_utc is null and b.user_days_since_registration != 'undefined'
                            then cast(b.user_days_since_registration as bigint)
                         else null end as bigint)))> 180 then 'd) >180'
end as user_days_since_registration
, case when customer_marketing_channel is not null then customer_marketing_channel
  when lower(user_registration_source) like '%fb_g%' then 'facebook'
  when lower(user_registration_channel) like '%viral%' then 'viral'
  else 'other'
end as user_registration_source
, count(*) as search_events
, count(distinct a.session_id) as search_sessions 
from  {{ ref('ga_events_search') }}  a 
left join dim_ga_session b
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
left join
new_account c
on a.user_id = c.ga_customer_id
left join
cust_data club
on a.user_id = club.ga_customer_id
and a.event_date = club.report_date
where 
a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 2,3,4,5,6,7,8,9,10,11,12