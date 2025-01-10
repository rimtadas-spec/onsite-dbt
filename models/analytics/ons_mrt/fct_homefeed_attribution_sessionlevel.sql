{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","home","level5"],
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

  count(distinct case when with_addtocart >0 and addtocart_firsthit > first_view_timestamp then a.session_id end) as  campaignproduct_with_addtocart,
  sum(case when addtocart_firsthit > first_view_timestamp then with_addtocart end) as campaignproduct_total_addtocart,

  count(distinct case when with_addtowishlist >0 and addtowishlist_firsthit > first_view_timestamp then a.session_id end) as  campaignproduct_with_addtowishlist,
  sum(case when addtowishlist_firsthit > first_view_timestamp then with_addtowishlist end) as campaignproduct_total_addtowishlist,

  count(distinct case when with_transaction >0 and transaction_firsthit > first_view_timestamp then a.session_id end) as campaignproduct_withtransaction,
  sum(case when transaction_firsthit > first_view_timestamp then with_transaction end) as campaignproduct_total_withtransaction,

  count(distinct case when productclick_firstevent > first_view_timestamp then a.session_id end) as  campaignproduct_with_productclick,
  sum(case when productclick_firstevent > first_view_timestamp then 1 end) as campaignproduct_total_productclicks

  from {{ ref('dt_homefeed_events_attribution') }} a 
    {% if is_incremental() %}
        where a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
    {% else %}
        where a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
    {% endif %}
  group by 1,2 ,3,4,5,6
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
a.* ,
-- here we flag if the type is a feed element (relevant for home feed calculations) 
lower(creative_name) in (select distinct lower(homefeed_elements) from {{ source('rd_playground', 'is_homefeed_element') }})
or lower(creative_name) like '%campaign carousel%'
or lower(promotion_id) like '%campaign_%' 
or lower(promotion_id) like '%product slider%' 
or lower(promotion_id) in (select distinct lower(homefeed_elements) from {{ source('rd_playground', 'is_homefeed_element') }})
as is_feed_element,
case when user_club like '%basic%' then '0_BASIC'
when user_club like '%10%' then '1_SILVER'
when user_club like '%20%' then '2_GOLD'
when user_club like '%30%' then '3_DIAMOND'
else 'undefined' end
user_club,
b.application_country, 
b.application_environment, 
b.device_category, 
b.user_days_since_registration,
cohort_timestamp_utc,
is_activated_account,
customer_activation_timestamp_utc,
customer_marketing_channel


from sessions_Aggr a 
left join {{ ref('dim_user_session') }}  b 
on a.event_date=b.event_date and a.session_id=b.session_id_adj 
{% if is_incremental() %}
    and b.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and b.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
