{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","home","level5","once","many"],
    )
}}

with 
sessions_Aggr as
(select 
a.user_id, 
a.session_id, 
a.event_date, 
creative_name, 
promotion_id,
location_id,
  count(distinct case when campaign_viewed >0 then a.session_id end) as campaign_viewed,
  count(distinct case when campaign_clicked >0 then a.session_id end) as campaign_clicked,

  count(distinct case when with_addtocart >0 and cast(addtocart_firsthit as timestamp) > cast(first_view_timestamp  as timestamp) then a.session_id end) as  campaignproduct_with_addtocart,
  sum(case when cast(addtocart_firsthit as timestamp) > cast(first_view_timestamp  as timestamp) then with_addtocart end) as campaignproduct_total_addtocart,

  count(distinct case when with_addtowishlist >0 and cast(addtowishlist_firsthit  as timestamp) > cast(first_view_timestamp  as timestamp) then a.session_id end) as  campaignproduct_with_addtowishlist,
  sum(case when cast(addtowishlist_firsthit as timestamp) > cast(first_view_timestamp as timestamp) then with_addtowishlist end) as campaignproduct_total_addtowishlist,

  count(distinct case when with_transaction >0 and cast(transaction_firsthit as timestamp) > cast(first_view_timestamp  as timestamp) then a.session_id end) as campaignproduct_withtransaction,
  sum(case when cast(transaction_firsthit as timestamp) > cast(first_view_timestamp as timestamp) then with_transaction end) as campaignproduct_total_withtransaction,

  count(distinct case when cast(productclick_firstevent as timestamp) > cast(first_view_timestamp as timestamp) then a.session_id end) as  campaignproduct_with_productclick,
  sum(case when cast(productclick_firstevent as timestamp) > cast(first_view_timestamp as timestamp) then 1 end) as campaignproduct_total_productclicks

  from {{ ref('dt_homefeed_events_attribution') }} a 
    {% if is_incremental() %}
        where a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
    {% else %}
        where a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
    {% endif %}
  group by 1,2 ,3,4,5,6
)

, new_customer as (
select ga_customer_id
     , cast(min(date( cast ( at_timezone ( with_timezone (cohort_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))))as timestamp(6)) as cohort_timestamp_utc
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
	and report_date between {{var("start_dt_2")}} AND {{var("end_dt_1")}}
  
  )
, new_account as (
select ga_customer_id
     , customer_vip_level
     , cast ( at_timezone ( with_timezone (customer_registration_initiation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_registration_initiation_timestamp_utc
     , cast ( at_timezone ( with_timezone (customer_activation_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6)) as customer_activation_timestamp_utc
     , is_activated_account
     , case when customer_subchannel_mapped = 'viral' then 'viral'
            when customer_subchannel_mapped in ('influencer', 'podcast')  then 'influencer'
            when customer_subchannel_mapped in ('facebook', 'instagram', 'snapchat', 'tiktok', 'pinterest') then 'paid_social'
            when customer_subchannel_mapped in ('affiliate', 'newsletter', 'print', 'parcelinserts') then 'partnership'
            else 'other'
       end as customer_marketing_channel
from {{ source('dat_core', 'dim_customer') }}

where ga_customer_id is not null
group by 1,2,3,4,5,6
) 

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
a.* ,
-- here we flag if the type is a feed element (relevant for home feed calculations) 
lower(creative_name) in (select distinct lower(homefeed_elements) from {{ source('rd_playground', 'is_homefeed_element') }})
--or lower(creative_name) like '%campaign carousel%'
--or lower(promotion_id) like 'campaign_%' 
or lower(promotion_id) like '%product slider%' 
or lower(promotion_id) in (select distinct lower(homefeed_elements) from {{ source('rd_playground', 'is_homefeed_element') }})
or lower(creative_name) like '%/topseller/%'
as is_feed_element,
case when cust_data.status_group is null then 'na'
      when cust_data.status_group !='nostatus' then cust_data.status_group
      else 'na' end as  user_club,
b.application_country, 
b.application_environment, 
b.device_category, 
try(cast((case when customer_registration_initiation_timestamp_utc is not null
                            then DATE_DIFF('day', customer_registration_initiation_timestamp_utc, start_timestamp_utc)
                         when customer_registration_initiation_timestamp_utc is null and user_days_since_registration != 'undefined'
                            then cast(user_days_since_registration as bigint)
                         else null end) as bigint)) as user_days_since_registration,
cohort_timestamp_utc,
is_activated_account,
customer_activation_timestamp_utc,
customer_marketing_channel,
customer_registration_initiation_timestamp_utc


from sessions_Aggr a 
left join {{ ref('dim_ga_sessions') }}  b 
on a.event_date=b.event_date and a.session_id=b.session_id 
{% if is_incremental() %}
    and b.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and b.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
left join
new_customer
on a.user_id = new_customer.ga_customer_id
left join
new_account
on a.user_id = new_account.ga_customer_id
left join cust_data
on a.user_id = cust_data.ga_customer_id
and a.event_date = cust_data.report_date