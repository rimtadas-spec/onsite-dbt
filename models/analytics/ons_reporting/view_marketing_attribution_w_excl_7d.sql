{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['day(_timestamp)']"},
      tags=["starburst","level7","many"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



with base as ( 
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , cast(a.order_date as timestamp) as _timestamp
     , a.order_date
     , a.order_timestamp_utc
     , a.order_code
     , a.event_date
     , a.event_timestamp_utc
     --
     -- count the touchpoint days before the order and inflate with 1
     -- this means that instead of 0 to 13, the returned values will be 1 to 14, where 1 means the two are on the same day - this was requested by demand
     , cast(date_diff('day', a.event_date, a.order_date) + 1 as bigint) as days_before_transaction
     --
     , a.session_id
     , a.customer_gender
     , a.customer_registration_channel
     , a.customer_club
     , a.customer_country_code
     , b.customer_segment
     , a.buyer_type
     --
     -- flag orders with an attribution touch
     , a.order_tracking_status != 'No Tracking' as with_attribution_touch
     --
     , a.event_traffic_campaign_attr_excl_7d as event_traffic_campaign_attr_excl
     , a.event_traffic_source_attr_excl_7d as event_traffic_source_attr_excl
     , a.event_traffic_medium_attr_excl_7d as event_traffic_medium_attr_excl
     , a.event_traffic_content_attr_excl_7d as event_traffic_content_attr_excl
     , trim(concat(coalesce(lower(a.event_traffic_source_attr_excl_7d),''),'-',coalesce(lower(a.event_traffic_medium_attr_excl_7d),''),'-',coalesce(lower(trim(a.event_traffic_campaign_attr_excl_7d)),'') )) as fcms_id
     --
     -- split the content parameter to it's individual parameters
	   , split_part(a.event_traffic_content_attr_excl_7d,':',1) as content_content
	   , split_part(a.event_traffic_content_attr_excl_7d,':',2) as content_section
	   , split_part(a.event_traffic_content_attr_excl_7d,':',3) as content_element
	   , case when regexp_like(split_part(a.event_traffic_content_attr_excl_7d,':',3), '(?i)^e-\d.+banner') then 'e-banner'
	   	      else regexp_replace(split_part(a.event_traffic_content_attr_excl_7d,':',3),'\d+_|\d_|_\d+|_\d|\d+|\d','')
	     end as content_element_grouped
	   , cast(regexp_extract(split_part(a.event_traffic_content_attr_excl_7d,':',3),'\d+|\d') as integer) as content_element_index
	   , split_part(a.event_traffic_content_attr_excl_7d,':',4) as content_gender
	   , regexp_extract(split_part(a.event_traffic_content_attr_excl_7d,':',5),'p-\d+|p-\d') as content_position -- the regex extract is to account for some known typos such as trailing '/'
     --
     --
     -- define message send date and key for newsletters, journeys and special campaigns
     , case when a.event_traffic_source_attr_excl_7d = 'special-campaign' 
                then lower(replace(substring(a.event_traffic_campaign_attr_excl_7d,4,strpos(a.event_traffic_campaign_attr_excl_7d,':',4)-4),':','_'))
            when a.event_traffic_source_attr_excl_7d in ('newsletter-daily','newsletter-bi-weekly','journey') 
                then lower(replace(substring(a.event_traffic_campaign_attr_excl_7d,4,strpos(a.event_traffic_campaign_attr_excl_7d,':',2)+1),':','_'))
       end as message_send_date_key
     --
     -- extract country from campaign parameter
     , upper(regexp_extract(a.event_traffic_campaign_attr_excl_7d,'^\w{2}(?=\:)')) as event_traffic_campaign_country
     --
     -- last touch measures
     , sum(coalesce(a.amt_nmv_anticipated_attributed_lt,0)) as amt_nmv_anticipated_attributed_lt
     , sum(coalesce(a.amt_pc_2_reported_anticipated_attributed_lt,0)) as amt_pc_2_reported_anticipated_attributed_lt
     , sum(coalesce(a.count_orders_attributed_lt,0)) as count_orders_attributed_lt
     , sum(coalesce(a.count_items_ordered_attributed_lt,0)) as count_items_ordered_attributed_lt
     -- session value measures
     , sum(a.amt_nmv_anticipated_attributed_sv) as amt_nmv_anticipated_attributed_sv
     , sum(a.amt_pc_2_reported_anticipated_attributed_sv) as amt_pc_2_reported_anticipated_attributed_sv
     , sum(a.count_orders_attributed_sv) as count_orders_attributed_sv
     , sum(a.count_items_ordered_attributed_sv) as count_items_ordered_attributed_sv
     --
from {{ ref('fct_marketing_attribution') }} a
--
left join 
     {{ source('dat_demand_mrt', 'fct_customer_segmentation_snapshot') }} b
on a.hyb_customer_id = b.hyb_customer_id
and a.order_date between date(b.dbt_valid_from) and coalesce(date(b.dbt_valid_to), date'2199-12-31')
--
where a.order_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27,28,29,30
)


, extrapolation as (
select order_date
	   , customer_country_code
     --
     -- last touch measures
	   , cast(sum(case when order_tracking_status != 'No Tracking' then amt_nmv_anticipated_attributed_lt end) as double) / cast(sum(amt_nmv_anticipated_attributed_lt) as double) as share_amt_nmv_anticipated_attributed_lt_tracked
	   , cast(sum(case when order_tracking_status != 'No Tracking' then amt_pc_2_reported_anticipated_attributed_lt end) as double) / cast(sum(amt_pc_2_reported_anticipated_attributed_lt) as double) as share_amt_pc_2_reported_anticipated_attributed_lt_tracked
     , cast(sum(case when order_tracking_status != 'No Tracking' then count_orders_attributed_lt end) as double) / cast(sum(count_orders_attributed_lt) as double) as share_count_orders_attributed_lt_tracked
     , cast(sum(case when order_tracking_status != 'No Tracking' then count_items_ordered_attributed_lt end) as double) / cast(sum(count_items_ordered_attributed_lt) as double) as share_count_items_ordered_attributed_lt_tracked
     -- session value measures
     , cast(sum(case when order_tracking_status != 'No Tracking' then amt_nmv_anticipated_attributed_sv end) as double) / cast(sum(amt_nmv_anticipated_attributed_sv) as double) as share_amt_nmv_anticipated_attributed_sv_tracked
	   , cast(sum(case when order_tracking_status != 'No Tracking' then amt_pc_2_reported_anticipated_attributed_sv end) as double) / cast(sum(amt_pc_2_reported_anticipated_attributed_sv) as double) as share_amt_pc_2_reported_anticipated_attributed_sv_tracked
     , cast(sum(case when order_tracking_status != 'No Tracking' then count_orders_attributed_sv end) as double) / cast(sum(count_orders_attributed_sv) as double) as share_count_orders_attributed_sv_tracked
     , cast(sum(case when order_tracking_status != 'No Tracking' then count_items_ordered_attributed_sv end) as double) / cast(sum(count_items_ordered_attributed_sv) as double) as share_count_items_ordered_attributed_sv_tracked
     --
from  {{ ref('fct_marketing_attribution') }}
where order_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)



select a.*
       --
       -- extrapolation factors
        -- last touch
      , cast(b.share_amt_nmv_anticipated_attributed_lt_tracked as double) as share_amt_nmv_anticipated_attributed_lt_tracked
      , cast(b.share_amt_pc_2_reported_anticipated_attributed_lt_tracked as double) as share_amt_pc_2_reported_anticipated_attributed_lt_tracked
      , cast(b.share_count_orders_attributed_lt_tracked as double) as share_count_orders_attributed_lt_tracked
      , cast(b.share_count_items_ordered_attributed_lt_tracked as double) as share_count_items_ordered_attributed_lt_tracked
        -- session value
      , cast(b.share_amt_nmv_anticipated_attributed_sv_tracked as double) as share_amt_nmv_anticipated_attributed_sv_tracked
      , cast(b.share_amt_pc_2_reported_anticipated_attributed_sv_tracked as double) as share_amt_pc_2_reported_anticipated_attributed_sv_tracked
      , cast(b.share_count_orders_attributed_sv_tracked as double) as share_count_orders_attributed_sv_tracked
      , cast(b.share_count_items_ordered_attributed_sv_tracked as double) as share_count_items_ordered_attributed_sv_tracked
      --
      -- extrapolated calculations
        -- last touch
      , cast(case when a.amt_nmv_anticipated_attributed_lt = 0 or b.share_amt_nmv_anticipated_attributed_lt_tracked = 0 then a.amt_nmv_anticipated_attributed_lt
                  else a.amt_nmv_anticipated_attributed_lt / b.share_amt_nmv_anticipated_attributed_lt_tracked
             end as double) as amt_nmv_anticipated_attributed_lt_extrapolated
        --            
      , cast(case when a.amt_pc_2_reported_anticipated_attributed_lt = 0 or b.share_amt_pc_2_reported_anticipated_attributed_lt_tracked = 0 then a.amt_pc_2_reported_anticipated_attributed_lt
                  else a.amt_pc_2_reported_anticipated_attributed_lt / b.share_amt_pc_2_reported_anticipated_attributed_lt_tracked
             end as double) as amt_pc_2_reported_anticipated_attributed_lt_extrapolated
        --            
      , cast(case when a.count_orders_attributed_lt = 0 or b.share_count_orders_attributed_lt_tracked = 0 then a.count_orders_attributed_lt
                  else a.count_orders_attributed_lt / b.share_count_orders_attributed_lt_tracked
             end as double) as count_orders_attributed_lt_extrapolated
        --            
      , cast(case when a.count_items_ordered_attributed_lt = 0 or b.share_count_items_ordered_attributed_lt_tracked = 0 then a.count_items_ordered_attributed_lt
                  else a.count_items_ordered_attributed_lt / b.share_count_items_ordered_attributed_lt_tracked
             end as double) as count_items_ordered_attributed_lt_extrapolated
        --
        -- session value
      , cast(case when a.amt_nmv_anticipated_attributed_sv = 0 or b.share_amt_nmv_anticipated_attributed_sv_tracked = 0 then a.amt_nmv_anticipated_attributed_sv
                  else a.amt_nmv_anticipated_attributed_sv / b.share_amt_nmv_anticipated_attributed_sv_tracked
             end as double) as amt_nmv_anticipated_attributed_sv_extrapolated
        --            
      , cast(case when a.amt_pc_2_reported_anticipated_attributed_sv = 0 or b.share_amt_pc_2_reported_anticipated_attributed_sv_tracked = 0 then a.amt_pc_2_reported_anticipated_attributed_sv
                  else a.amt_pc_2_reported_anticipated_attributed_sv / b.share_amt_pc_2_reported_anticipated_attributed_sv_tracked
             end as double) as amt_pc_2_reported_anticipated_attributed_sv_extrapolated
        --            
      , cast(case when a.count_orders_attributed_sv = 0 or b.share_count_orders_attributed_sv_tracked = 0 then a.count_orders_attributed_sv
                  else a.count_orders_attributed_sv / b.share_count_orders_attributed_sv_tracked
             end as double) as count_orders_attributed_sv_extrapolated
        --            
      , cast(case when a.count_items_ordered_attributed_sv = 0 or b.share_count_items_ordered_attributed_sv_tracked = 0 then a.count_items_ordered_attributed_sv
                  else a.count_items_ordered_attributed_sv / b.share_count_items_ordered_attributed_sv_tracked
             end as double) as count_items_ordered_attributed_sv_extrapolated      
      --
from base a
left join
     extrapolation b
on a.order_date = b.order_date
and a.customer_country_code = b.customer_country_code
-- where order_code = '2146529858' --2025-11-06