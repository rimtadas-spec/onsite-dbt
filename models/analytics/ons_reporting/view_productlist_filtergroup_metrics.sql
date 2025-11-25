{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
    partition_by={'field': 'event_date','data_type': 'date'},
      tags=["starburst","growthbook","level4","once","many"],
    on_schema_change='append_new_columns',
    )
}}


-- setup date variables
{% if is_incremental() %}
    {% set start_date = var("start_dt_2") %}
{% else %}
    {% set start_date = "'2024-07-01'" %}
{% endif %}

{% set end_date = var("end_dt_1") %}

 

--Aggregate on session level

with session_aggr as (
select 
a.user_id,
a.session_id,
a.event_date,
item_list_name,
filter_group,
is_luxury,
user_club,
application_country,
application_environment,
user_days_since_registration, 
user_registration_source, 
device_category,

 -- count(*) as product_impressions,
  count(distinct case when with_addtocart >0 and addtocart_first_timestamp_utc > list_first_timestamp_utc then a.session_id end) as  qty_addtocart,
  sum(case when addtocart_first_timestamp_utc > list_first_timestamp_utc then with_addtocart end) as cnt_addtocart,


  count(distinct case when with_addtowishlist >0 and addtowishlist_first_timestamp_utc > list_first_timestamp_utc then a.session_id end) as  qty_addtowishlist,
  sum(case when addtowishlist_first_timestamp_utc > list_first_timestamp_utc then with_addtowishlist end) as cnt_addtowishlist,

  count(distinct case when with_transaction >0 and transaction_first_timestamp_utc > list_first_timestamp_utc then a.session_id end) as qty_withtransaction,
  sum(case when transaction_first_timestamp_utc > list_first_timestamp_utc then with_transaction end) as cnt_withtransaction,

  count(distinct case when select_item_first_timestamp_utc > list_first_timestamp_utc then a.session_id end) as  qty_with_productclick,
  sum(case when select_item_first_timestamp_utc > list_first_timestamp_utc then 1 end) as cnt_productclicks

  from {{ ref('dt_productlist_filtergroup') }}  a 
  where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
  group by 1,2 ,3,4,5,6,7,8,9,10,11,12
)


, final as (
  select event_date,
  lower(item_list_name) as item_list_name,
  filter_group,
  is_luxury,
  user_club,
  application_country,
  application_environment,
  user_days_since_registration,
  user_registration_source,
  device_category,
  cast(count(distinct session_id) as double) as unique_list_views, 
  cast(sum(qty_with_productclick) as double) as unique_list_productclicks,
  cast(sum(qty_addtocart) as double) as unique_list_addtocarts, 
  cast(sum(qty_addtowishlist) as double) as unique_list_addtowishlists,
  cast(sum(qty_withtransaction) as double)  as unique_list_transactions,

  cast(sum(cnt_productclicks) as double) as count_productclicks,
  cast(sum(cnt_addtocart) as double) as count_addtocarts,
  cast(sum(cnt_addtowishlist) as double) as count_addtowishlists,
  cast(sum(cnt_withtransaction) as double) as count_transactions,
  cast(count(case when session_id is not null then session_id end) as double) as count_list_views


  from session_aggr a 
  group by 1,2 ,3,4,5,6,7,8,9,10
)
select *,
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from final