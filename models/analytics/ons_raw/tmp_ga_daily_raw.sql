{{
    config(
      materialized='table',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level0"],
    )
}}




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