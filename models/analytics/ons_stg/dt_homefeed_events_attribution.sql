{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","home","once"],
    )
}}

with select_item_base as (
-- Aggregate productclicks, together with first hit 
select session_id, event_date, item_list_name,
  item_id, 
  CASE WHEN LOWER(item_list_name) LIKE '%/designers/%' THEN SPLIT_PART(item_list_name, '/', 3) END AS DESIGNER_ID,
  min(event_timestamp_utc) as productclick_firstevent
  from {{ ref('ga_events_select_item') }} a  
  {% if is_incremental() %}
    where event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    where event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
  group by 1,2,3,4,5
)

-- Fix the designer list so we can map it 
,select_item_mapped as (
select a.session_id, a.event_date,
CASE WHEN LOWER(item_list_name) LIKE '%/designers/%' THEN 
     CONCAT(SPLIT_PART(item_list_name, '/', 1), '/', SPLIT_PART(item_list_name, '/', 2), '/', b.designer_name) 
ELSE item_list_name END AS item_list_name,
a.item_id, a.productclick_firstevent
from select_item_base a 
left join iceberg.dat_core.dim_designer b
 on lower(a.designer_id)=lower(cast(b.designer_id as varchar))
)


-- Here we join on the clicks to the list data
-- The join is done on session and product list, so in case the user clicks multiple products on the same list, we get multiple lines
-- The reasin is that we need the specific item_id, in order to check later if this item_id was added to cart or purchased later in 
,campaigns_and_clicks as (
  select a.element_type,
    a.event_date,
    a.session_id,
    a.user_id,
    a.creative_name,
    lower(a.promotion_id) as promotion_id,
    a.location_id,
    a.campaign_viewed,
    a.campaign_clicked,
    a.first_view_timestamp,
    a.first_click_timestamp,
    lower(b.item_list_name) as item_list_name,
    case when a.creative_name = 'HomeFilterChips' then null else b.item_id end as item_id,
    case when a.creative_name = 'HomeFilterChips' then null else b.productclick_firstevent end as productclick_firstevent
  from {{ ref('dt_homefeed_views_clicks') }}  a 
  left join select_item_mapped b 
            on a.session_id=b.session_id 
            and a.event_date=b.event_date 
            and POSITION(LOWER(promotion_id) IN LOWER(item_list_name)) > 0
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
where element_type != 'sliders'
and (a.promotion_id not like '%supercategory%' or a.promotion_id is null)
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
union all

select a.element_type,
a.event_date,
a.session_id,
a.user_id,
a.creative_name,
lower(a.promotion_id) as promotion_id,
a.location_id,
a.campaign_viewed,
a.campaign_clicked,
a.first_view_timestamp,
a.first_click_timestamp,
lower(case when a.campaign_clicked >0 then a.creative_name else null end) as item_list_name,
case when a.campaign_clicked >0 then a.promotion_id else null end as item_id,
case when a.campaign_clicked >0 then a.first_click_timestamp else null end as productclick_firstevent
from {{ ref('dt_homefeed_views_clicks') }} a
where element_type = 'sliders'
and (a.promotion_id not like '%supercategory%' or a.promotion_id is null)
and a.creative_name not in ('wl low stock', 'wl price drop')
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}    

union all
select a.element_type,
    a.event_date,
    a.session_id,
    a.user_id,
    a.creative_name,
    lower(a.promotion_id) as promotion_id,
    a.location_id,
    a.campaign_viewed,
    a.campaign_clicked,
    a.first_view_timestamp,
    a.first_click_timestamp,
    lower(b.item_list_name) as item_list_name,
    b.item_id,
    b.productclick_firstevent
  from {{ ref('dt_homefeed_views_clicks') }}  a 
  left join select_item_mapped b 
            on a.session_id=b.session_id 
            and a.event_date=b.event_date 
            and (LOWER(promotion_id) like '%supercategory%' and lower(b.item_list_name) like '%supercategory%')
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
where element_type != 'sliders'
and a.promotion_id like '%supercategory%'
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}

)

, sliders_w_a2c_button as (
select a.element_type,
a.event_date,
a.session_id,
a.user_id,
a.creative_name,
lower(a.promotion_id) as promotion_id,
a.location_id,
a.campaign_viewed,
a.campaign_clicked,
a.first_view_timestamp,
a.first_click_timestamp,
lower(case when a.campaign_clicked >0 then a.creative_name else null end) as item_list_name,
case when a.campaign_clicked >0 then a.promotion_id else null end as item_id,
case when a.campaign_clicked >0 then a.first_click_timestamp else null end as productclick_firstevent
from {{ ref('dt_homefeed_views_clicks') }} a
where element_type = 'sliders'
and a.creative_name in ('wl low stock', 'wl price drop')
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}    
)


--################### For the items, get a2 events ##########################
, addtocart as
(
select a.user_id, session_id, a.event_date,
item_id,
min(event_timestamp_utc) as addtocart_firsthit
from {{ ref('ga_events') }} a
where event_name='add_to_cart'
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
group by 1,2,3,4
)

, addtocart_button as
(
select a.user_id, session_id, a.event_date, item_list_name,
item_id,
min(event_timestamp_utc) as addtocart_firsthit
from {{ ref('ga_events') }} a
where event_name='add_to_cart'
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
group by 1,2,3,4,5
)

, addtowishlist as
(
select a.user_id, session_id, a.event_date,
item_id,
min(event_timestamp_utc) as addtowishlist_firsthit
from {{ ref('ga_events') }} a
where 
event_name='add_to_wishlist'
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
group by 1,2,3,4
)



--###################For the items, get transaction events ##########################

-- get all transaction events on product level, group by USER and add the first hitnumber

, transactions as
(
select a.user_id, session_id_adj as session_id,
a.event_date,
item_id,
min(event_timestamp_utc) as transaction_firsthit
from {{ ref('ga_events') }} a
where event_name='purchase'
{% if is_incremental() %}
    and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
{% else %}
    and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
{% endif %}
group by 1,2,3,4
)

---################### 7. Join on the add to carts and transactions to clicks data  ##########################

select 
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
a.element_type,
a.event_date,
a.session_id,
a.user_id,
a.creative_name,
a.promotion_id,
a.location_id,
a.campaign_viewed,
a.campaign_clicked,
a.first_view_timestamp,
a.first_click_timestamp,
a.item_list_name,
a.item_id,
a.productclick_firstevent,
case when a2.addtocart_firsthit is not null then 1 end as with_addtocart,
a2.addtocart_firsthit,
case when a2w.addtowishlist_firsthit is not null then 1 end as with_addtowishlist, 
a2w.addtowishlist_firsthit,
case when tr.transaction_firsthit is not null then 1 end as with_transaction, 
tr.transaction_firsthit

  from campaigns_and_clicks a 
  left join addtocart a2 on a.session_id=a2.session_id and a.event_date=a2.event_date and a.item_id = a2.item_id
  left join addtowishlist a2w on a.session_id=a2w.session_id and a.event_date=a2w.event_date and a.item_id = a2w.item_id
  left join transactions tr on a.session_id=tr.session_id and a.event_date=tr.event_date and a.item_id = tr.item_id

  union all

select 
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
a.element_type,
a.event_date,
a.session_id,
a.user_id,
a.creative_name,
a.promotion_id,
a.location_id,
a.campaign_viewed,
a.campaign_clicked,
a.first_view_timestamp,
a.first_click_timestamp,
a.item_list_name,
a.item_id,
a.productclick_firstevent,
max(case when a2.addtocart_firsthit is not null then 1 end) as with_addtocart,
min(a2.addtocart_firsthit) as addtocart_firsthit,
max(case when a2w.addtowishlist_firsthit is not null then 1 end) as with_addtowishlist, 
min(a2w.addtowishlist_firsthit) as addtowishlist_firsthit,
max(case when tr.transaction_firsthit is not null then 1 end) as with_transaction, 
min(tr.transaction_firsthit) as transaction_firsthit

  from sliders_w_a2c_button a 
  left join addtocart_button a2 on a.session_id=a2.session_id and a.event_date=a2.event_date 
  and (a.item_id = a2.item_id or (a.promotion_id=a2.item_id and a.creative_name =a2.item_list_name))
  left join addtowishlist a2w on a.session_id=a2w.session_id and a.event_date=a2w.event_date and a.item_id = a2w.item_id
  left join transactions tr on a.session_id=tr.session_id and a.event_date=tr.event_date 
  and (a.item_id = tr.item_id  or (a.promotion_id=tr.item_id and a2.item_id is not null))
  group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15