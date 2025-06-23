{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level","many"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



-- get impressions
with impressions as (
select event_date
     , session_id
     , session_id_adj
     , user_id
     , item_list_name
     , is_luxury
     , search_source
     , min(event_timestamp_utc) as first_list_impression_timestamp_utc
     , min(case when active_filter_flag = true then event_timestamp_utc end) as first_list_impression_w_filter_timestamp_utc
from {{ ref('ga_events_view_item_list') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and item_list_name not like '%wishlist%'
and user_id is not null
group by 1,2,3,4,5,6,7
)


-- get clicks
, clicks as (
select event_date
     , session_id
     , user_id
     , item_list_name
     , is_luxury
     , item_id
     , min(event_timestamp_utc) as first_list_click_timestamp_utc
     , min(case when active_filter_flag = true then event_timestamp_utc end) as first_list_click_w_filter_timestamp_utc
     , count(event_timestamp_utc) as count_item_list_clicks
     , count(case when active_filter_flag = true then event_timestamp_utc end) as count_item_list_clicks_w_filter
from {{ ref('ga_events_select_item') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and user_id is not null
group by 1,2,3,4,5,6
)


-- views and clicks base
, views_and_clicks as (
select a.*
     , b.item_id
     , b.first_list_click_timestamp_utc
     , b.first_list_click_w_filter_timestamp_utc
     , b.count_item_list_clicks
     , b.count_item_list_clicks_w_filter
from impressions a 
left join 
     clicks b
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.item_list_name = b.item_list_name
and a.is_luxury = b.is_luxury
)



-- get add to cart events
, addtocart as (
select user_id
     , session_id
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
     , session_id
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
     , session_id_adj as session_id
     , item_id
     , min(event_timestamp_utc) as first_transaction_timestamp_utc
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'purchase'
group by 1,2,3,4
)


-- get session and user dimensions
, dim_user_session as (
select event_date
     , session_id_adj
     , user_id
     , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
     , device_category as device_category
     , application_country
     , case when user_club = 'status_group_basic' then 'basic'
			when user_club = 'status_group_10' then 'silver'
			when user_club = 'status_group_20' then 'gold'
			when user_club = 'status_group_30' then 'diamond'
			else null
	   end as user_club
     , cast(user_days_since_registration as integer) as user_days_since_registration
     , case when cast(user_days_since_registration as integer) is null then 'n/a'
            when cast(user_days_since_registration as integer) between 0 and 6 then '0 to 7 days'
            when cast(user_days_since_registration as integer) between 7 and 28 then '8 to 28 days'
            when cast(user_days_since_registration as integer) >28 then '>28 days'
            else 'other'
       end as user_days_since_registration_grp
     , case when lower(user_registration_source_acquisition) like '%fb_g%' then 'facebook'
            when lower(user_Registration_Channel) like '%viral%' then 'viral'
            else 'other'
       end as user_registration_source
from {{ ref('dim_user_session') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- join all engagement and dimension data to views_and_clicks base
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.event_date
     , a.session_id
     , a.session_id_adj
     , a.user_id
     , dim.application_environment
     , dim.device_category
     , dim.application_country
     , dim.user_club
     , dim.user_days_since_registration
     , dim.user_days_since_registration_grp
     , dim.user_registration_source
     , a.item_id
     , a.item_list_name
     , a.is_luxury
     , a.search_source
     , a.first_list_impression_timestamp_utc
     , a.first_list_impression_w_filter_timestamp_utc
     , a.first_list_click_timestamp_utc
     , a.first_list_click_w_filter_timestamp_utc
     --
     -- calculate addto-* and transaction flags
     , a2c.first_addtocart_timestamp_utc is not null as with_addtocart
     , a2c.first_addtocart_timestamp_utc
     , a2w.first_addtowishlist_timestamp_utc is not null as with_addtowishlist
     , a2w.first_addtowishlist_timestamp_utc
     , tr.first_transaction_timestamp_utc is not null as with_transaction
     , tr.first_transaction_timestamp_utc
     --
     , a.count_item_list_clicks
     , a.count_item_list_clicks_w_filter
     --
from views_and_clicks a 
left join addtocart a2c        on a.event_date = a2c.event_date and a.session_id = a2c.session_id and a.item_id = a2c.item_id 
left join addtowishlist a2w    on a.event_date = a2w.event_date and a.session_id = a2w.session_id and a.item_id = a2w.item_id
left join transactions tr      on a.event_date = tr.event_date and a.session_id = tr.session_id and a.item_id = tr.item_id and a.user_id = tr.user_id
left join dim_user_session dim on a.event_date = dim.event_date and a.session_id_adj = dim.session_id_adj
