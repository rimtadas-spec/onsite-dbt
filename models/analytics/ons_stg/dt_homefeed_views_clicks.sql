{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","home","once"],
    )
}}



with 
-- Get all campaign elements
-- Aggregate on the promo/location id, and for each case get the first timestamp event

promotion_events as (
select session_id, 
user_id,  
event_date, 
case when creative_name = 'webshophomepagebanner' and lower(promotion_id) like '%vip_point%' then 'appinstallbanner'
  else creative_name end as creative_name, 
promotion_id, 
location_id ,
count(distinct case when event_name ='view_promotion' then session_id end) as campaign_viewed, 
count(distinct case when event_name ='select_promotion' then session_id end) as campaign_clicked,

min(case when event_name ='view_promotion' then event_timestamp_utc end) as campaign_firstevent_view, 
min(case when event_name ='select_promotion' then event_timestamp_utc end) as campaign_firstevent_click
from 
{{ ref('ga_events') }}
where event_name in ('view_promotion','select_promotion')
{% if is_incremental() %}
    and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
and lower(creative_name) not in ('loyaltyheader') -- Loyaltyheader is handled in a coming step, because this is a mix of different event types
group by 1,2,3,4,5,6
)
,favouritedesignerseeall as(
--getting the designer name in the field promotion_id for the creative name favouritedesignerseeall
select session_id,
user_id,
event_date,
creative_name,
promotion_id,
location_id,
campaign_viewed,
campaign_clicked,
campaign_firstevent_view,
campaign_firstevent_click,
case when creative_name= 'favouritedesignerseeall' then designer_name end as designer_name_favouritedesignerseeall
from promotion_events a
left join iceberg.dat_core.dim_designer b
on cast(b.designer_id as varchar) = cast(SPLIT_PART(promotion_id, '_', 2) as varchar)
)
-- Extract the parts in the designerslider so that we can rearrange and map to a productlist later on
-- structure of promoid for designerslider:  women/Designers/marc o'polo 
,designer_details as (
select session_id,
user_id,
event_date,
creative_name,
case when creative_name= 'favouritedesignerseeall' then designer_name_favouritedesignerseeall else  promotion_id end as promotion_id,
location_id,
campaign_viewed,
campaign_clicked,
campaign_firstevent_view,
campaign_firstevent_click, 
case when (lower(creative_name) like '%designerslider%' or lower(creative_name) like '%designericon%')  
    then SPLIT_PART(promotion_id, '/', 2) end as designer_name,
case when (lower(creative_name) like '%designerslider%' or lower(creative_name) like '%designericon%')  
    then SPLIT_PART(promotion_id, '/', 1) end as designer_gender
from favouritedesignerseeall
)



-- fix the promotion id name for the designer slider and category icons so it can be matched to item list
-- for category icons, we use a mapping table (a google sheet) that can be updated once new icons are added
,campaigns_category_designer_details as 
(select a.user_id, a.session_id,a.event_date, a.creative_name,
  case 
    when lower(creative_name) like '%categoryicons%' 
    then coalesce(lower(trim(b.Category_ProductLists)),
     case when lower(a.promotion_id) like 'female/%' 
          then regexp_replace(lower(a.promotion_id), '(?i)female', 'women') 
    when lower(a.promotion_id) like 'male/%' 
    then regexp_replace(lower(a.promotion_id), '(?i)male', 'men')  
        else lower(a.promotion_id) end) 
    when (lower(creative_name) like '%designerslider%' or lower(creative_name) like '%designericon%')  
    then concat(designer_gender,'/Designers/',designer_name)     
        else promotion_id 
  end as promotion_id, 
location_id,
a.campaign_viewed,
a.campaign_clicked, 
a.campaign_firstevent_view, 
a.campaign_firstevent_click
from designer_details a 
left join {{ source('rd_playground', 'categoryquicklinks_mapping') }} b
on case when lower(a.promotion_id) like 'female/%' 
        then regexp_replace(lower(a.promotion_id), '(?i)female', 'women') 
        when lower(a.promotion_id) like 'male/%' 
        then regexp_replace(lower(a.promotion_id), '(?i)male', 'men')  
    else lower(a.promotion_id) end=lower(trim(b.Category_QuickLink))
)


--################### Get all slider impressions and clicks ##########################

-- The product sliders contains product impressions, thus we need to use these for impressions and clicks 

,sliders as (
  select a.user_id, 
  a.session_id, 
  a.event_date, 
  lower(a.item_list_name) as creative_name, 
  lower(a.item_id) as promotion_id,
  cast(a.item_list_index as varchar) as location_id,
  count(distinct a.session_id) as campaign_viewed, 
  count(distinct b.session_id) as campaign_clicked,

  min(a.event_timestamp_utc) as campaign_firsthit_view, 
  min(b.event_timestamp_utc) as campaign_firsthit_click 
  
    FROM {{ ref('ga_events_view_item_list_index') }}   a 
    left join {{ ref('ga_events_select_item') }}  b 
    on  a.event_date = b.event_date and 
        a.session_id = b.session_id and 
        lower(a.item_list_name) = lower(b.item_list_name)  and
        a.item_id = b.item_id and
        lower(b.page_screen) like '%home%'
        {% if is_incremental() %}
            and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
        {% else %}
            and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
        {% endif %}
        {% if is_incremental() %}
            and b.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
        {% else %}
            and b.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
        {% endif %}

    where 
 (
    lower(a.item_list_name) in ( 'slider home',
                                 'standard designer',
                                 'favourite designer',
                                 'your recently viewed items',
                                 'product ad',
                                 'favourite designer new in'
                                 , 'wl low sock'
                                 , 'wl price drop')
     or lower(a.item_list_name) in (select distinct lower(homefeed_elements) from {{ source('rd_playground', 'is_homefeed_element') }})
     or lower(a.item_list_name) like '%/topseller/%' 
     or lower(a.item_list_name) like '%home%slider%'
     or lower(a.item_list_id) like '%product%slider%'
     or lower(a.item_list_name) like '%slider%home%') -- adjust what sliders are relevant for home here */
    and lower(a.page_screen) like '%home%'
    {% if is_incremental() %}
           and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
       {% endif %}
    group by 1,2,3,4,5,6
)


--################### Get all click header infos ##########################

--## The click in header is split into being normal promotion events and some are click events. 

, loyaltyheader as (
  select user_id,  
  session_id, 
  event_date, 
  'LoyaltyHeader' as creative_name, 
  case 
    when lower(creative_name) in ('loyaltyheader') then lower(promotion_id)
    when event_name in ('click_header_element') then lower(element) end as promotion_id, 
    NULL as location_id ,
  count(distinct case when lower(creative_name) in ('loyaltyheader') and event_name ='view_promotion' then session_id end) as campaign_viewed, 
  count(distinct case when event_name = 'click_header_element' or  event_name ='select_promotion' then session_id end) as campaign_clicked,

  min(current_timestamp) as campaign_firstevent_view, 
  min(current_timestamp) as campaign_firstevent_click
  from {{ ref('ga_events') }}
  where   ( event_name in ('click_header_element') OR lower(creative_name) in ('loyaltyheader')) 
    {% if is_incremental() %}
    and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
    {% else %}
    and event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
    {% endif %}
  group by 1,2,3,4,5,6
)

---adding homefeed filter chips usage
, filter_chip_clicks as (

select event_date 
, min(event_timestamp_utc) as first_click_timestamp
, session_id
, user_id
, filter_value
from {{ ref('ga_events') }}
    {% if is_incremental() %}
    where event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
    {% else %}
    where event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
    {% endif %}
and event_name = 'apply_filter'
and lower(page_screen) like '%home%'
and lower(filter_group) = 'favourite designer new in'
group by 1,3,4,5

)
, impressions as (
select event_date
, event_timestamp_utc
, session_id
, user_id
, 'favourite designer new in' as impression_type
, '' as designer_id
from {{ ref('ga_events_view_item_list') }}
    {% if is_incremental() %}
    where event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
    {% else %}
    where event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
    {% endif %}
and lower(page_screen) like '%home%'
and lower(item_list_name) = 'favourite designer new in'
group by 1,2,3,4,5,6

union all

select event_date
, event_timestamp_utc
, session_id
, user_id
, 'favouritedesignerseeall' as impression_type
, promotion_id as desgner_id
from {{ ref('ga_events') }}
    {% if is_incremental() %}
    where event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
    {% else %}
    where event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
    {% endif %}
and event_name = 'view_promotion'
and lower(creative_name) = 'favouritedesignerseeall'
and lower(page_screen) like '%home%'
group by 1,2,3,4,5,6
),
first_impression_session as (
select event_date
, min(event_timestamp_utc) as first_view_timestamp
, session_id
, user_id
from impressions
group by 1,3,4
)


--################### MERGE campaigns, sliders and loyaltyheader data ##########################


select 
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
'campaigns' as element_type,
event_date,
session_id,
user_id,
creative_name,
promotion_id,
cast(location_id as varchar) as location_id,
cast(campaign_viewed as double) as campaign_viewed,
cast(campaign_clicked as double) as campaign_clicked,
campaign_firstevent_view as first_view_timestamp,
campaign_firstevent_click as first_click_timestamp
from campaigns_category_designer_details 

union

select
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
'sliders' as element_type,
event_date,
session_id,
user_id,
creative_name,
promotion_id,
cast(location_id as varchar) as location_id,
cast(campaign_viewed as double) as campaign_viewed,
cast(campaign_clicked as double) as campaign_clicked,
campaign_firsthit_view as first_view_timestamp,
campaign_firsthit_click as first_click_timestamp
from sliders

union 

select
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
'loyaltyheader' as element_type,
event_date,
session_id,
user_id,
creative_name,
promotion_id,
cast(location_id as varchar) as location_id,
cast(campaign_viewed as double) as campaign_viewed,
cast(campaign_clicked as double) as campaign_clicked,
campaign_firstevent_view as first_view_timestamp,
campaign_firstevent_click as first_click_timestamp
from loyaltyheader

union all

select
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
'homefilterchips' as element_type,
a.event_date,
a.session_id,
a.user_id,
'HomeFilterChips' as creative_name,
case when filter_value is null then 'no_filter_chip_applied' else filter_value end as promotion_id,
cast(NULL as varchar) as location_id,
cast(case when first_view_timestamp is not null then 1 else 0 end as double) as campaign_viewed,
cast(case when first_click_timestamp is not null then 1 else 0 end as double) as campaign_clicked,
first_view_timestamp as first_view_timestamp,
first_click_timestamp as first_click_timestamp
from first_impression_session a
left join
filter_chip_clicks b
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.user_id = b.user_id