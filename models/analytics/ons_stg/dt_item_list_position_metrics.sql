{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



-- get impressions per item
with item_impressions as (
select event_date
     , session_id_adj
     , user_id
     , item_list_name
     , is_luxury
     , item_id
     , try_cast(item_list_index as integer) as item_list_index
     --
     , try(split(item_id,'__')[1]) as product_id
     , try(split(item_id,'__')[2]) as product_color_code
     --
     --
     -- first impression timestamps -- per item
     , min(event_timestamp_utc) as first_impression_timestamp_utc
     --
     -- impression counts -- per item
     , count(event_timestamp_utc) as count_list_impressions

     -- distinct impression counts
     , count(distinct item_id) as unique_item_impressions
from {{ ref('ga_events_view_item_list_index') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_list_name not like '%wishlist%'
and user_id is not null
and (active_filter is null
  or regexp_like(lower(active_filter), '(?i)undefined') 
  or lower(active_filter) like '%friendly_category%')
group by 1,2,3,4,5,6,7
)


-- get clicks
, clicks as (
select event_date
     , session_id_adj
     , user_id
     , item_list_name
     , is_luxury
     , item_id
     , try_cast(item_list_index as integer) as item_list_index
     , min(event_timestamp_utc) as first_click_timestamp_utc
     , count(event_timestamp_utc) as count_list_clicks
from {{ ref('ga_events_select_item') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
and (active_filter is null
  or regexp_like(lower(active_filter), '(?i)undefined')
  or lower(active_filter) like '%friendly_category%')
group by 1,2,3,4,5,6,7
)


-- views and clicks base
, views_and_clicks as (
select *
     -- the impression counts and the discount are pre-calculated on a list level and the clicks are on product level
     -- we calculate a rank, so that we can deduplicate the impression counts
     , row_number() over (partition by event_date, session_id_adj, item_list_name, item_list_index, is_luxury order by first_impression_timestamp_utc, first_click_timestamp_utc) as rn
from (
      select a.*
           , b.first_click_timestamp_utc
           , b.count_list_clicks
      from item_impressions a 
      left join 
           clicks b
      on a.event_date = b.event_date
      and a.session_id_adj = b.session_id_adj
      and a.item_list_name = b.item_list_name
      and a.is_luxury = b.is_luxury
      and a.item_id = b.item_id
      and a.item_list_index = b.item_list_index
     )
)


-- get add to cart events
, addtocart as (
select user_id
     , session_id_adj
     , event_date
     , item_id
     , min(event_timestamp_utc) as first_addtocart_timestamp_utc
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'add_to_cart'
group by 1,2,3,4
)


-- get add to wishlist events
, addtowishlist as (
select user_id
     , session_id_adj
     , event_date
     , item_id
     , min(event_timestamp_utc) as first_addtowishlist_timestamp_utc
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'add_to_wishlist'
group by 1,2,3,4
)


-- get all transaction events
, transactions as (
select user_id
     , event_date
     , session_id_adj
     , item_id
     , min(event_timestamp_utc) as first_transaction_timestamp_utc
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'purchase'
group by 1,2,3,4
)


-- join all engagement and dimension data to views_and_clicks base
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.session_id_adj
     , a.user_id
     , a.item_id
     , a.item_list_name
     , a.is_luxury
     , a.item_list_index
     , a.first_impression_timestamp_utc
     , a.first_click_timestamp_utc
     --
     -- calculate addto-* and transaction flags
     , a2c.first_addtocart_timestamp_utc is not null as with_addtocart
     , a2c.first_addtocart_timestamp_utc
     , a2w.first_addtowishlist_timestamp_utc is not null as with_addtowishlist
     , a2w.first_addtowishlist_timestamp_utc
     , tr.first_transaction_timestamp_utc is not null as with_transaction
     , tr.first_transaction_timestamp_utc
     --
     -- impression and click metrics - dedup by rn
     , cast(case when rn = 1 then a.count_list_impressions end as double) as count_list_impressions
     , cast(case when rn = 1 then a.unique_item_impressions end as double) as unique_item_impressions
     , cast(case when rn = 1 then a.count_list_clicks end as double) as count_list_clicks
     --
     --
from views_and_clicks a 
left join addtocart a2c     on a.event_date = a2c.event_date and a.session_id_adj = a2c.session_id_adj and a.item_id = a2c.item_id 
left join addtowishlist a2w on a.event_date = a2w.event_date and a.session_id_adj = a2w.session_id_adj and a.item_id = a2w.item_id
left join transactions tr   on a.event_date = tr.event_date and a.session_id_adj = tr.session_id_adj and a.item_id = tr.item_id and a.user_id = tr.user_id
