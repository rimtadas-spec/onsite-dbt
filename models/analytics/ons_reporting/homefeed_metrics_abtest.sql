{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["home","level7"],
    )
}}

{% set start_date = "'2025-10-01'" %}
{% set end_date   = "'2025-11-30'" %}

-- setup date variables
{% set start_date = var("start_dt_43") %}
{% set end_date   = var("end_dt_1") %}



with assignments as (
select user_id
  	 , experiment_id
  	 , variation_id
     , min(date(start_timestamp_utc)) as start_date
from {{ ref('dim_growthbook_experiment_assignment') }}
where experiment_id like '%ue%'
group by 1,2,3
)

, dup_variation as (
select user_id
     , experiment_id
     , count(distinct variation_id) as no_of_variations
from assignments
group by 1,2
)
    
, gb_assignment as (
select start_date
     , a.user_id
     , a.experiment_id
     , variation_id
     , no_of_variations > 1 as double_assignment
from assignments a
left join
     dup_variation b
on a.user_id = b.user_id
and a.experiment_id = b.experiment_id
)


, homefeed as (
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , cast(a.event_date as timestamp) as _timestamp
     , a.user_id
     , user_club
     , application_country_id
     , case when regexp_like(application_environment,'(?i)web') then 1
     	    when regexp_like(application_environment,'(?i)app_i') then 2
     	    when regexp_like(application_environment,'(?i)app_android') then 3
     	    else 999
       end as application_environment_id 
     , device_category_id
     , case when cast(user_days_since_registration as int) between 0 and 7 then 'a) 0 to 7 days'
            when cast(user_days_since_registration as int) between 8 and 28 then 'b) 8 to 28 days'
            when cast(user_days_since_registration as int) between 29 and 60 then 'c) 29 to 60 days'
            when cast(user_days_since_registration as int) between 61 and 90 then 'd) 61 to 90 days'
            when cast(user_days_since_registration as int)> 90 then 'e) >90 days'
            else 'z) other'
       end as user_days_since_registration_grp
     , case when cast(cohort_timestamp_utc as date) is null then 'z) other'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int)<0 then 'a) Before 1st purchase'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 0 and 7 then 'b) 0 to 7 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 8 and 28 then 'c) 8 to 28 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 29 and 60 then 'd) 29 to 60 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 61 and 90 then 'e) 61 to 90 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int)> 90 then 'f) >90 days'
            else 'z) other'
       end as user_days_since_first_purchase_grp
     , level
     , homefeed_element
     , is_feed_element
     , creative_name
     , promotion_id
     , location_id
     , try_cast(case when promotion_id like '%campaign_%' then replace(promotion_id, 'campaign_','')
     				 when promotion_id like '%campaignday_%' then replace(promotion_id, 'campaignday_','') end as decimal(38,0)
     		   ) as tracking_campaign_id
     , sum(sessions_viewed) as sessions_viewed
     , sum(sessions_clicked) as sessions_clicked
     , sum(sessions_addtocart) as sessions_addtocart
     , sum(sessions_addtowishlist) as sessions_addtowishlist
     , sum(sessions_transactions) as sessions_transactions
     , sum(sessions_product_clicked) as sessions_product_clicked
from {{ ref('view_homefeed_user_metrics') }} a
--
left join
     {{ ref('dim_onsite_application_country_id_pbi') }} b
on lower(a.application_country) = lower(b.application_country)
--
left join
	 {{ ref('dim_onsite_device_category_id_pbi') }} d
on a.device_category = d.device_category
--
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , cast(a.event_date as timestamp) as _timestamp
     , experiment_id
     , variation_id
     , double_assignment
     , user_club
     , application_country_id
     , application_environment_id 
     , device_category_id
     , user_days_since_registration_grp
     , user_days_since_first_purchase_grp
     , level
     , homefeed_element
     , is_feed_element
     , creative_name
     , promotion_id
     , location_id
     , tracking_campaign_id
     , cast(sum(sessions_viewed) as int) as sessions_viewed
     , cast(sum(sessions_clicked) as int) as sessions_clicked
     , cast(sum(sessions_addtocart) as int) as sessions_addtocart
     , cast(sum(sessions_addtowishlist) as int) as sessions_addtowishlist
     , cast(sum(sessions_transactions) as int) as sessions_transactions
     , cast(sum(sessions_product_clicked) as int) as sessions_product_clicked
     , cast(count(distinct a.user_id) as int) as users
from gb_assignment e
inner join
     homefeed a
on a.user_id = e.user_id
and a.event_date >= e.start_date
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19





---------------------------------
/*
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , cast(a.event_date as timestamp) as _timestamp
     , experiment_id
     , variation_id
     , double_assignment
     , user_club
     , application_country_id
     , case when regexp_like(application_environment,'(?i)web') then 1
     	    when regexp_like(application_environment,'(?i)app_i') then 2
     	    when regexp_like(application_environment,'(?i)app_android') then 3
     	    else 999
       end as application_environment_id 
     , device_category_id
     , case when cast(user_days_since_registration as int) between 0 and 7 then 'a) 0 to 7 days'
            when cast(user_days_since_registration as int) between 8 and 28 then 'b) 8 to 28 days'
            when cast(user_days_since_registration as int) between 29 and 60 then 'c) 29 to 60 days'
            when cast(user_days_since_registration as int) between 61 and 90 then 'd) 61 to 90 days'
            when cast(user_days_since_registration as int)> 90 then 'e) >90 days'
            else 'z) other'
       end as user_days_since_registration_grp
    --  , customer_marketing_channel
     , case when cast(cohort_timestamp_utc as date) is null then 'z) other'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int)<0 then 'a) Before 1st purchase'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 0 and 7 then 'b) 0 to 7 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 8 and 28 then 'c) 8 to 28 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 29 and 60 then 'd) 29 to 60 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int) between 61 and 90 then 'e) 61 to 90 days'
            when cast(date_diff('day',cast(cohort_timestamp_utc as date), event_date) as int)> 90 then 'f) >90 days'
            else 'z) other'
       end as user_days_since_first_purchase_grp
     , level
     , homefeed_element
     , is_feed_element
     , creative_name
     , promotion_id
     , location_id
     , try_cast(case when promotion_id like '%campaign_%' then replace(promotion_id, 'campaign_','')
     				when promotion_id like '%campaignday_%' then replace(promotion_id, 'campaignday_','') end as decimal(38,0)
     		  ) as tracking_campaign_id
     , cast(sum(sessions_viewed) as int) as sessions_viewed
     , cast(sum(sessions_clicked) as int) as sessions_clicked
     , cast(sum(sessions_addtocart) as int) as sessions_addtocart
     , cast(sum(sessions_addtowishlist) as int) as sessions_addtowishlist
     , cast(sum(sessions_transactions) as int) as sessions_transactions
     , cast(sum(sessions_product_clicked) as int) as sessions_product_clicked
     , count(distinct a.user_id) as users
from gb_assignment e
inner join
     {{ ref('view_homefeed_user_metrics') }} a
on a.user_id = e.user_id
and a.event_date >= e.start_date
--
left join
     {{ ref('dim_onsite_application_country_id_pbi') }} b
on lower(a.application_country) = lower(b.application_country)
--
left join
	 {{ ref('dim_onsite_device_category_id_pbi') }} d
on a.device_category = d.device_category
--
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18
*/