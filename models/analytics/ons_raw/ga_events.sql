{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level1"],
    )
}}


-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


with dim_ga_sessions as (
select event_date
     , session_id
     , data_source_
     , session_id_adj
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


select b.data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
	 , a.event_date
	 , a.event_timestamp_local
	 , a.event_timestamp_utc
	 , a.event_name
	 , a.session_id
	 , b.session_id_adj
	 , a.user_pseudo_id
	 , a.user_id
	 , a.payment_type
	 , a.transaction_id
	 , a.value_local
	 , a.screen_name_full
	 , a.screen_name_clean
	 , a.page_full
	 , a.page_clean
	 , a.page_screen
	 , a.item_list_name 
	 , a.item_list_id
	 , a.item_list_index
	 , a.is_luxury
	 , a.gender
	 , a.item_id
	 , a.promotion_id
	 , a.creative_name
	 , a.event_traffic_source
	 , a.event_traffic_medium
	 , a.event_traffic_campaign
	 , a.location_id
	 , a.filter_group
	 , a.page_load
     , a.search_results
     , a.search_term
     , a.search_source
	 , a.checkout_express
	 , a.checkout_coupon
	 , a.filter_value
	 , a.click_type
	 , a.element
	 , a.navigation_tree
	 , a.selected_size
	 , a.designer_click_option
	 , a.cart_qty
	 , a.favourite_designer
	 , a.method
	 , a.error_message
	 , a.sorting_group
	 , a.apply_sorting
	 , a.active_filter
	 , a.invitation_campaign
     , a.experiment_id
     , a.variation_id
     , a.voucher_category
     , a.voucher_type
     , a.voucher_value
	 , a.registration_id
	 , a.acq_anonymous_id
	 , a.cart_type
	 , a.game_type
	 , a.game_prize_won
	 , a.quantity
	 , a.invitation_code
     , a.timer_hash
     , a.section_position
	 , a.size_type
	 , a.active_product_image
	 , a.event_traffic_content_raw     
	 , a.event_traffic_content
	 , a.with_vendor_size
from {{ ref('tmp_ga_daily_raw') }} a
left join 
	 dim_ga_sessions b
on a.event_date = b.event_date and a.session_id = b.session_id 
where a.event_name != 'view_item_list'
and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )