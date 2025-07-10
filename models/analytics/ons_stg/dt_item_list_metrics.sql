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
     --
     , try(split(item_id,'__')[1]) as product_id
     , try(split(item_id,'__')[2]) as product_color_code
     --
     -- first search source - per item
     , array_agg(search_source order by event_timestamp_utc)[1] as search_source
     --
     -- first impression timestamps -- per item
     , min(event_timestamp_utc) as first_impression_timestamp_utc
     , min(case when active_filter_flag = true then event_timestamp_utc end) as first_impression_w_filter_timestamp_utc
     --
     -- impression counts -- per item
     , count(event_timestamp_utc) as count_list_impressions
     , count(case when active_filter_flag = true then event_timestamp_utc end) as count_list_impressions_w_filter
     --
from {{ ref('ga_events_view_item_list_index') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_list_name not like '%wishlist%'
and user_id is not null
group by 1,2,3,4,5,6
)


-- get discounts per day
, discount_rates as (
select report_date
     , product_id
     , product_color_code
     , amt_rrp
     , amt_sales_price
from {{ ref('dim_product_item_discount') }}
where report_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- join discounts to impressions and aggregate to date, session_id, item_list_name, is_luxury
, impressions as (
select a.event_date
     , a.session_id_adj
     , a.user_id
     , a.item_list_name
     , a.is_luxury
     --
     -- first search source - drop item granilarity
     , array_agg(a.search_source order by a.first_impression_timestamp_utc)[1] as search_source
     --
     -- first timestamps -- drop item granularity
     , min(a.first_impression_timestamp_utc) as first_impression_timestamp_utc
     , min(a.first_impression_w_filter_timestamp_utc) as first_impression_w_filter_timestamp_utc
     --
     -- impression counts -- drop item granularity
     , sum(a.count_list_impressions) as count_list_impressions
     , sum(a.count_list_impressions_w_filter) as count_list_impressions_w_filter
     --
     -- distinct impression counts
     , count(distinct item_id) as unique_item_impressions
     , count(case when count_list_impressions_w_filter > 0 then item_id end) as unique_item_impressions_w_filter
     --
     -- discount rate 
     , sum(amt_rrp * count_list_impressions) as amt_rrp_total
     , sum(amt_sales_price * count_list_impressions) as amt_sales_price_total
from item_impressions a
left join discount_rates b on a.event_date = b.report_date and a.product_id = b.product_id and a.product_color_code = b.product_color_code
group by 1,2,3,4,5
)


-- get clicks
, clicks as (
select event_date
     , session_id_adj
     , user_id
     , item_list_name
     , is_luxury
     , item_id
     , min(event_timestamp_utc) as first_click_timestamp_utc
     , min(case when active_filter_flag = true then event_timestamp_utc end) as first_click_w_filter_timestamp_utc
     , count(event_timestamp_utc) as count_list_clicks
     , count(case when active_filter_flag = true then event_timestamp_utc end) as count_list_clicks_w_filter
from {{ ref('ga_events_select_item') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
group by 1,2,3,4,5,6
)


-- views and clicks base
, views_and_clicks as (
select *
     -- the impression counts and the discount are pre-calculated on a list level and the clicks are on product level
     -- we calculate a rank, so that we can deduplicate the impression counts
     , row_number() over (partition by event_date, session_id_adj, item_list_name, is_luxury order by first_impression_timestamp_utc, first_click_timestamp_utc) as rn
from (
      select a.*
           , b.item_id
           , b.first_click_timestamp_utc
           , b.first_click_w_filter_timestamp_utc
           , b.count_list_clicks
           , b.count_list_clicks_w_filter
      from impressions a 
      left join 
           clicks b
      on a.event_date = b.event_date
      and a.session_id_adj = b.session_id_adj
      and a.item_list_name = b.item_list_name
      and a.is_luxury = b.is_luxury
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
     , a.search_source
     , a.first_impression_timestamp_utc
     , a.first_impression_w_filter_timestamp_utc
     , a.first_click_timestamp_utc
     , a.first_click_w_filter_timestamp_utc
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
     , cast(case when rn = 1 then a.count_list_impressions_w_filter end as double) as count_list_impressions_w_filter
     , cast(case when rn = 1 then a.unique_item_impressions end as double) as unique_item_impressions
     , cast(case when rn = 1 then a.unique_item_impressions_w_filter end as double) as unique_item_impressions_w_filter
     , cast(case when rn = 1 then a.count_list_clicks end as double) as count_list_clicks
     , cast(case when rn = 1 then a.count_list_clicks_w_filter end as double) as count_list_clicks_w_filter
     --
     -- discount rate metrics - dedup by rn
     , cast(case when rn = 1 then a.amt_rrp_total end as double) as amt_rrp_total
     , cast(case when rn = 1 then a.amt_sales_price_total end as double) as amt_sales_price_total
     --
from views_and_clicks a 
left join addtocart a2c     on a.event_date = a2c.event_date and a.session_id_adj = a2c.session_id_adj and a.item_id = a2c.item_id 
left join addtowishlist a2w on a.event_date = a2w.event_date and a.session_id_adj = a2w.session_id_adj and a.item_id = a2w.item_id
left join transactions tr   on a.event_date = tr.event_date and a.session_id_adj = tr.session_id_adj and a.item_id = tr.item_id and a.user_id = tr.user_id
