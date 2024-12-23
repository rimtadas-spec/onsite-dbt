{{
    config(
      materialized='table',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level0"],
    )
}}


with base as (
select *
     , coalesce(
          regexp_extract( split_part(screen_name_full,'?',1), '\b\/{1}.*')         -- screens with a domain and subdomain but no htm -> eg. https://www.bestsecret.com/auth0/universal-login/callback / https://www.bestsecret.com/acquisition/viral-product-share
        , regexp_extract( split_part(screen_name_full,'?',1), '\/{1}.*htm')        -- screens without a domain and subdomain but with htm -> eg. /cart_success.htm
        , regexp_extract( split_part(screen_name_full,'?',1), '.*(?=#)')           -- screens with domain and subdomain nor htm - edge case that have # instead of ? / -> eg. https://www.bestsecret.com#%3a~%3atext%3dbestsecret%...
        , regexp_extract( split_part(screen_name_full,'?',1), '.*(?= - deeplink)') -- screens with ' - deeplink' in their name -> eg. search results product list - deeplink
        , split_part(screen_name_full,'?',1)
       ) as screen_name_clean
     , regexp_extract( split_part(page_full,'?',1), '\b\/{1}.*') as page_clean -- strip dmain and subdomain, and ? parameter from page
from {{ source('ga_daily_raw', 'tmp_ga_daily_raw') }}
where event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
)


select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	   , cast(event_timestamp_utc at time zone 'Europe/Berlin' as timestamp(6)) as event_timestamp_local
	   , cast(event_timestamp_utc at time zone 'UTC' as timestamp(6)) as event_timestamp_utc
     , event_name
     , session_id
     , user_pseudo_id
     , user_id
     , payment_type
     , transaction_id
     , cast(value_local as double) as value_local
     , screen_name_full
     , screen_name_clean
     , page_full
     , page_clean
     , coalesce(
            (case when regexp_like(screen_name_clean, '^\/home|^\/new\.htm|^new$|^home$|https\:\/\/www\.bestsecret\.com$') then 'home' else screen_name_clean end)
          , (case when regexp_like(page_clean, '^\/home|^\/new\.htm') then '/home.htm' else page_clean end)
       ) as page_screen
     , case when item_list_name in ('(not set)','') then null else item_list_name end as item_list_name
     , case when item_list_id in ('(not set)','') then null else item_list_id end as item_list_id
	   , try(cast(item_list_index as bigint)) as item_list_index
	   , coalesce(is_luxury,false) = true as is_luxury
     , case when gender = 'female' then 'women'
            when gender = 'male'   then 'men'
            else gender
       end as gender
     , case when item_id in ('(not set)','') then null else item_id end as item_id
     , case when promotion_id in ('(not set)','') then null else promotion_id end as promotion_id
     , case when creative_name in ('(not set)','') then null else creative_name end as creative_name
     , case when event_traffic_source in ('(not set)','') then null else event_traffic_source end as event_traffic_source
     , case when event_traffic_medium in ('(not set)','') then null else event_traffic_medium end as event_traffic_medium
     , event_traffic_campaign
     , cast(location_id as bigint) as location_id
     , filter_group
     , page_load
     , search_results
     , search_term
     , search_source
     , coalesce(checkout_express,false) = true as checkout_express
     , checkout_coupon
     , filter_value
     , click_type
     , element
     , navigation_tree
     , selected_size
     , designer_click_option
	   , cast(cart_qty as double) as cart_qty
	   , coalesce(favourite_designer,false) = true as favourite_designer
     , method
     , error_message
     , sorting_group
     , apply_sorting
     , active_filter
     , invitation_campaign
     , experiment_id
     , cast(variation_id as bigint) as variation_id
     , voucher_category
     , voucher_type
     , voucher_value
     , registration_id
     , acq_anonymous_id
     , cart_type
     , game_type
     , game_prize_won
from base

/*
select 'ga4' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	   , cast(event_timestamp_utc at time zone 'Europe/Berlin' as timestamp(6)) as event_timestamp_local
	   , cast(event_timestamp_utc at time zone 'UTC' as timestamp(6)) as event_timestamp_utc
     , event_name
     , session_id
     , user_pseudo_id
     , user_id
     , payment_type
     , transaction_id
     , cast(value_local as double) as value_local
     , screen_name_full
     , page_full
     , page_screen
     , item_list_name
     , item_list_id
	   , cast(item_list_index as bigint) as item_list_index
	   , coalesce(is_luxury,false) = true as is_luxury
     , gender
     , item_id
     , promotion_id
     , creative_name
     , event_traffic_source
     , event_traffic_medium
     , event_traffic_campaign
     , cast(location_id as bigint) as location_id
     , filter_group
     , page_load
     , search_results
     , search_term
     , search_source
     , coalesce(checkout_express,false) = true as checkout_express
     , checkout_coupon
     , filter_value
     , click_type
     , element
     , navigation_tree
     , selected_size
     , designer_click_option
	   , cast(cart_qty as double) as cart_qty
	   , coalesce(favourite_designer,false) = true as favourite_designer
     , method
     , error_message
     , sorting_group
     , apply_sorting
     , active_filter
     , invitation_campaign
     , experiment_id
     , cast(variation_id as bigint) as variation_id
     , voucher_category
     , voucher_type
     , voucher_value
     , registration_id
     , acq_anonymous_id
     , cart_type
     , game_type
     , game_prize_won
from {{ source('ga_daily_raw', 'tmp_ga_daily_raw') }}
where event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
*/