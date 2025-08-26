{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["starburst","level7","many"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}




select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , order_date
     , order_timestamp_utc
     , order_code
     , event_date
     , event_timestamp_utc
     --
     -- count the touchpoint days before the order and inflate with 1
     -- this means that instead of 0 to 13, the returned values will be 1 to 14, where 1 means the two are on the same day - this was requested by demand
     , cast(date_diff('day', event_date, order_date) + 1 as bigint) as days_before_transaction
     --
     , session_id
     , customer_gender
     , customer_registration_channel
     , customer_club
     , buyer_type
     --
     , event_traffic_campaign_attr_excl_7d as event_traffic_campaign_attr_excl
     , event_traffic_source_attr_excl_7d as event_traffic_source_attr_excl
     , event_traffic_medium_attr_excl_7d as event_traffic_medium_attr_excl
     , event_traffic_content_attr_excl_7d as event_traffic_content_attr_excl
     , trim(concat(coalesce(lower(event_traffic_source_attr_excl_7d),''),'-',coalesce(lower(event_traffic_medium_attr_excl_7d),''),'-',coalesce(lower(trim(event_traffic_campaign_attr_excl_7d)),'') )) as fcms_id
     --
     -- split the content parameter to it's individual parameters
	   , split_part(event_traffic_content_attr_excl_7d,':',1) as content_content
	   , split_part(event_traffic_content_attr_excl_7d,':',2) as content_section
	   , split_part(event_traffic_content_attr_excl_7d,':',3) as content_element
	   , case when regexp_like(split_part(event_traffic_content_attr_excl_7d,':',3), '(?i)^e-\d.+banner') then 'e-banner'
	   	      else regexp_replace(split_part(event_traffic_content_attr_excl_7d,':',3),'\d+_|\d_|_\d+|_\d|\d+|\d','')
	     end as content_element_grouped
	   , cast(regexp_extract(split_part(event_traffic_content_attr_excl_7d,':',3),'\d+|\d') as integer) as content_element_index
	   , split_part(event_traffic_content_attr_excl_7d,':',4) as content_gender
	   , regexp_extract(split_part(event_traffic_content_attr_excl_7d,':',5),'p-\d+|p-\d') as content_position -- the regex extract is to account for some known typos such as trailing '/'
     --
     --
     -- define message send date and key for newsletters, journeys and special campaigns
     , case when event_traffic_source_attr_excl_7d = 'special-campaign' 
                then lower(replace(substring(event_traffic_campaign_attr_excl_7d,4,strpos(event_traffic_campaign_attr_excl_7d,':',4)-4),':','_'))
            when event_traffic_source_attr_excl_7d in ('newsletter-daily','newsletter-bi-weekly','journey') 
                then lower(replace(substring(event_traffic_campaign_attr_excl_7d,4,strpos(event_traffic_campaign_attr_excl_7d,':',2)+1),':','_'))
       end as message_send_date_key
     --
     -- extract country from campaign parameter
     , upper(regexp_extract(event_traffic_campaign_attr_excl_7d,'^\w{2}(?=\:)')) as event_traffic_campaign_country
     --
     -- last touch measures
     , sum(amt_nmv_anticipated_attributed_lt) as amt_nmv_anticipated_attributed_lt
     , sum(amt_pc_2_reported_anticipated_attributed_lt) as amt_pc_2_reported_anticipated_attributed_lt
     , sum(count_orders_attributed_lt) as count_orders_attributed_lt
     , sum(count_items_ordered_attributed_lt) as count_items_ordered_attributed_lt
     -- session value measures
     , sum(amt_nmv_anticipated_attributed_sv) as amt_nmv_anticipated_attributed_sv
     , sum(amt_pc_2_reported_anticipated_attributed_sv) as amt_pc_2_reported_anticipated_attributed_sv
     , sum(count_orders_attributed_sv) as count_orders_attributed_sv
     , sum(count_items_ordered_attributed_sv) as count_items_ordered_attributed_sv
     --
from {{ ref('fct_marketing_attribution') }}
where order_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26
