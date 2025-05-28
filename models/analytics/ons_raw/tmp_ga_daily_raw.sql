{{
    config(
      materialized='table',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level0"],
    )
}}


-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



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
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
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
     , case when item_list_name in ('(not set)','','(none)') then null else item_list_name end as item_list_name
     , case when item_list_id in ('(not set)','','(none)') then null else item_list_id end as item_list_id
	, try(cast(item_list_index as bigint)) as item_list_index
	, coalesce(is_luxury,false) = true as is_luxury
     , case when gender = 'female' then 'women'
            when gender = 'male'   then 'men'
            else gender
       end as gender
     , case when item_id in ('(not set)','','(none)') then null else item_id end as item_id
     , case when promotion_id in ('(not set)','','(none)') then null else promotion_id end as promotion_id
     , case when creative_name in ('(not set)','','(none)') then null else creative_name end as creative_name
     , case when event_traffic_source in ('(not set)','','(none)') then null else event_traffic_source end as event_traffic_source
     , case when event_traffic_medium in ('(not set)','','(none)') then null else event_traffic_medium end as event_traffic_medium
     , regexp_replace(event_traffic_campaign,'(?i)%(25)*3a', ':') as event_traffic_campaign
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
     , cast(quantity as bigint) as quantity
     , invitation_code
     , timer_hash
     , cast(section_position as bigint) as section_position
     , size_type
     , active_product_image
	 -- keep the raw content parameter for reference
     , event_traffic_content as event_traffic_content_raw    
	 -- fix know typos in the content parameter - the macro 'transform_traffic_content' is defined in /macros/transform_traffic_content.sql
     , concat(
             {{ transform_traffic_content( "split_part(event_traffic_content,':',1)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',2)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',3)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',4)" ) }} , ':' ,
             {{ transform_traffic_content( "split_part(event_traffic_content,':',5)" ) }}
            ) as event_traffic_content
     , with_vendor_size
from base
