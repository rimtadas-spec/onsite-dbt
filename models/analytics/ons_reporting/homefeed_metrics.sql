{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","home","level7"],
    )
}}



-- setup date variables
{% set start_date = var("start_dt_2") %}
{% set end_date   = var("end_dt_1") %}


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , cast(a.event_date as timestamp) as _timestamp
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
     , customer_marketing_channel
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
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15