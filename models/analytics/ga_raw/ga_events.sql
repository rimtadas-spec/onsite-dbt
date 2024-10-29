{{
    config(
      unique_key='event_date',
	  partition_by={'field': 'event_date','data_type': 'date'},
      cluster_by=["event_name"],
      tags=["starburst","level1"],
    )
}}



select a.event_date
	 , cast(a.event_timestamp_utc at time zone 'Europe/Berlin' as timestamp(6)) as event_timestamp_local
	 , cast(a.event_timestamp_utc at time zone 'UTC' as timestamp(6)) as event_timestamp_utc
	 , a.event_name
	 , a.session_id
	 , b.session_id_adj
	 , a.user_pseudo_id
	 , a.user_id
	 , a.payment_type
	 , a.transaction_id
	 , cast(a.value_local as double) as value_local
	 , a.screen_name_full
	 , a.page_full
	 , a.page_screen
	 , a.item_list_name 
	 , a.item_list_id
	 , cast(a.item_list_index as bigint) as item_list_index
	 , coalesce(a.is_luxury,false) = true as is_luxury
	 , a.gender
	 , a.item_id
	 , a.promotion_id
	 , a.creative_name
	 , a.event_traffic_source
	 , a.event_traffic_medium
	 , a.event_traffic_campaign
	 , cast(a.location_id as bigint) as location_id
	 , a.filter_group
	 , a.page_load
     , a.search_results
     , a.search_term
     , a.search_source
	 , coalesce(a.checkout_express,false) = true as checkout_express
	 , a.checkout_coupon
	 , a.filter_value
	 , a.click_type
	 , a.element
	 , a.navigation_tree
	 , a.selected_size
	 , a.designer_click_option
	 , cast(a.cart_qty as double) as cart_qty
	 , coalesce(a.favourite_designer,false) = true as favourite_designer
	 , a.method
	 , a.error_message
	 , a.sorting_group
	 , a.apply_sorting
	 , a.active_filter
	 , a.invitation_campaign
     , a.experiment_id
     , cast(a.variation_id as bigint) as variation_id
     , a.voucher_category
     , a.voucher_type
     , a.voucher_value
	 , a.registration_id
	 , a.acq_anonymous_id
	 , a.cart_type
	 --
	 , b.ga_source
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from {{ source('ga_daily_raw', 'tmp_daily_ga4_raw') }} a
left join {{ source('ga_daily_raw', 'ga_sessions_dim') }} b
on a.event_date = b.event_date and a.session_id = b.session_id 
--
{% if is_incremental() %}
    and b.event_date >= {{var("start_dt_2")}}
{% endif %}
--
where a.event_name != 'view_item_list'