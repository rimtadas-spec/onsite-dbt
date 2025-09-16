{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["starburst", "level3","once","many"],
	  on_schema_change='append_new_columns',
    )
}}

with listvisits_base as (
  SELECT
    a.event_date,
    a.session_id_adj,
    a.user_id,
    lower(item_list_name) as item_list_name,
    is_luxury = true as is_luxury,
    case when active_filter IS NOT NULL
     AND NOT REGEXP_LIKE(active_filter, '(?i)undefined|object') 
     then active_filter else 'no_filter' end as active_filter,
    min(event_timestamp_utc) as list_firsthit
  FROM {{ ref('ga_events_view_item_list') }} a
WHERE
  lower(item_list_name) NOT LIKE '%wishlist%'
  AND user_id is not null
         -- Conditional for incremental or full refresh
       {% if is_incremental() %}
           and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and event_date BETWEEN DATE('2024-07-01') AND {{var("end_dt_1")}}
       {% endif %}
group by 1,2,3,4,5,6
)
, productclicks as (
select  
user_id, 
session_id_adj, 
event_date, 
lower(item_list_name) as item_list_name,
is_luxury = true as is_luxury,
  item_id,
  case when active_filter IS NOT NULL
     AND NOT REGEXP_LIKE(active_filter, '(?i)undefined|object') 
     then active_filter else 'no_filter' end as active_filter, 
  min(event_timestamp_utc) as select_item_firsthit
  from {{ ref('ga_events_select_item') }} a  
  where user_id is not null 
        -- Conditional for incremental or full refresh
       {% if is_incremental() %}
           and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and event_date BETWEEN DATE('2024-07-01') AND {{var("end_dt_1")}}
       {% endif %}
 group by 1,2,3,4,5,6,7
)
,views_and_clicks as (
select a.* , 
b.item_id, b.select_item_firsthit
from listvisits_base a 
left join productclicks b 
on a.session_id_adj = b.session_id_adj
and a.event_date = b.event_date
and a.item_list_name = b.item_list_name
and a.is_luxury = b.is_luxury
and a.active_filter = b.active_filter
)



----5. Get add-to-* events ##########################
, addtocart as
(
select a.user_id, session_id_adj, a.event_date,
item_id,
min(event_timestamp_utc) as addtocart_firsthit
from {{ ref('ga_events') }} a
where 
event_name='add_to_cart'
       -- Conditional for incremental or full refresh
       {% if is_incremental() %}
           and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and event_date BETWEEN DATE('2024-07-01') AND {{var("end_dt_1")}}
       {% endif %}
group by 1,2,3,4
)

, addtowishlist as
(
select a.user_id, session_id_adj, a.event_date,
item_id,
min(event_timestamp_utc) as addtowishlist_firsthit
from {{ ref('ga_events') }} a
where 
event_name='add_to_wishlist'
       -- Conditional for incremental or full refresh
       {% if is_incremental() %}
           and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and event_date BETWEEN DATE('2024-07-01') AND {{var("end_dt_1")}}
       {% endif %}
group by 1,2,3,4
)


--6. Get transaction events ##########################

-- get all transaction events on product level, group by USER and add the first hitnumber

, transactions as
(
select a.user_id, a.event_date, session_id_adj,
item_id,
min(event_timestamp_utc) as transaction_firsthit
from {{ ref('ga_events') }} a
where  event_name = 'purchase'
       -- Conditional for incremental or full refresh
       {% if is_incremental() %}
           and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and event_date BETWEEN DATE('2024-07-01') AND {{var("end_dt_1")}}
       {% endif %}
group by 1,2,3,4
)



-- 7. Join on the add to carts and transactions to clicks data  ##########################
, merged as (
  select a.*,
  case when a2.addtocart_firsthit is not null then 1 end as with_addtocart, a2.addtocart_firsthit,
  case when a2w.addtowishlist_firsthit is not null then 1 end as with_addtowishlist, a2w.addtowishlist_firsthit,
  case when tr.transaction_firsthit is not null then 1 end as with_transaction, tr.transaction_firsthit

  from views_and_clicks a 
  left join addtocart a2 on a.session_id_adj=a2.session_id_adj and a.event_date=a2.event_date and a.item_id = a2.item_id 
  left join addtowishlist a2w on a.session_id_adj=a2w.session_id_adj and a.event_date=a2w.event_date and a.item_id = a2w.item_id
  left join transactions tr on a.user_id=tr.user_id and a.event_date=tr.event_date and a.item_id = tr.item_id and a.session_id_adj=tr.session_id_adj
)
, session_details as (
select distinct a.user_id,
a.session_id_adj, a.event_date, a.item_list_name, a.list_firsthit,  active_filter,
a.item_id, 
a.select_item_firsthit, 
a.with_addtocart, a.addtocart_firsthit, 
a.with_addtowishlist,  a.addtowishlist_firsthit, 
a.with_transaction, a.transaction_firsthit,
lower(application_Environment) as application_Environment, 
b.user_Club, 
b.application_Country,
cast(user_Days_Since_Registration as integer) as user_Days_Since_Registration,
case 
  when lower(user_registration_source_acquisition) like '%fb_g%' then 'facebook'
  when lower(user_Registration_Channel) like '%viral%' then 'viral'
  else 'other'
end as user_registration_source, 
a.is_luxury,
--Below columns are filled from 2024-07-01 onwards only
lower(b.device_category) as device_category
from merged a
left join  {{ ref('dim_user_session') }} b 
on a.session_id_adj = b.session_id_adj
and a.event_date = b.event_date
) 
select distinct
user_id,
session_id_adj as session_id,
event_date,
item_list_name,
cast(list_firsthit as timestamp(6)) as list_first_timestamp_utc, 
case when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%color%' then 'color'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%my%size%' then 'mysize'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%size%' then 'size'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%price%' then 'price'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%relativesaving%' or LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%discount%' then 'discount'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%pattern%' then 'pattern'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%collection%' then 'collection'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%material%' then 'material'
    when active_filter is null or REGEXP_LIKE(active_filter, '(?i)undefined|object') or LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) ='' then 'no_filter'
    else LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) end as filter_group,
item_id, 
cast(select_item_firsthit as timestamp(6)) as select_item_first_timestamp_utc, 
with_addtocart,
cast(addtocart_firsthit as timestamp(6)) as addtocart_first_timestamp_utc, 
with_addtowishlist,
cast(addtowishlist_firsthit as timestamp(6)) as addtowishlist_first_timestamp_utc, 
with_transaction,
cast(transaction_firsthit as timestamp(6)) as transaction_first_timestamp_utc,
application_environment, 
user_club, 
application_country,
user_days_since_registration,
user_registration_source, 
is_luxury,
device_category,
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from 
session_details a,
    UNNEST(SPLIT(a.active_filter, ',')) AS t(filter_group_seperated)