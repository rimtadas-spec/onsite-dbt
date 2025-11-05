{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["starburst","level6","many"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
     -- for attribution processing - 14 days for attribution events = 0 to 13
	 -- we also add 1 day buffer - this way we can calculate the 14 days based on the timestamp
	 -- for example of the order is early in the day, the 14th day is technically the 15th day to keep 24hrs before the order timestamp
{% set start_date_attr = "date_add('day', " ~ -14 ~ ", date(" ~ start_date ~ ") )" %}



-- get session dimension data
with dim_ga_sessions as (
select event_date
     , session_id
     , max(case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end) as application_environment
     , max(device_category) as device_category
	 , max(case when user_club = 'status_group_basic' then 'basic'
	 			when user_club = 'status_group_10' then 'silver'
				when user_club = 'status_group_20' then 'gold'
				when user_club = 'status_group_30' then 'diamond'
				else null
	   	   end) as user_club
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)


-- get customer dimensions from backend data
, dim_customer as (
select ga_customer_id
     , max(customer_gender) as customer_gender
	 , max(customer_subchannel_mapped) as customer_registration_channel
from {{ source('dat_core', 'dim_customer') }}
group by 1
)


-- get first order timestamp per customer
, first_cohort as (
select ga_customer_id
     , cast( at_timezone( with_timezone( min(cohort_timestamp), 'Europe/Berlin'), 'UTC') as timestamp (6)) as cohort_timestamp_utc
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
group by 1
)


-- get excluded journeys
, excluded_journeys as (
select array_join( array_agg( lower(campaign_id) order by campaign_id), '|') as excluded_journeys_list
from {{ source('dmd_mrt_marketing', 'dim_journeys') }}
where exclude_from_revenue_attribution = true
)
, cust_data as (
	select a.*
	from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
	where report_date between date( {{ start_date }} ) and date( {{ end_date }} )
  
  )

-- get order data
, base as (
select o.order_date
     , o.order_timestamp_utc
     , o.order_code
     , o.hyb_customer_id
     , o.ga_customer_id
     , cust.customer_gender
	 , cust.customer_registration_channel
     -- take tracking value if it exists and if not, take backend value
	 , coalesce(case when club.status_group is null then 'na'
	 					when club.status_group!='nostatus' then club.status_group
						else 'na' end, 'na') as customer_club
	--  , fc.cohort_timestamp_utc
	 -- identify the buyer type based on the first cohort timestamp
	 , case when o.order_timestamp_utc > fc.cohort_timestamp_utc then 'existing' else 'new' end as buyer_type
     , o.session_id as order_session_id
     , o.country_code_backend as customer_country_code
     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.application_environment, o.application_environment_backend) as order_application_environment
     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.device_category, replace(o.device_backend,'phone','mobile')) as device_category
     , o.is_tracked as ga_order_tracked
    --  , o.amt_pc_2_reported
    --  , o.amt_nmv
    --  , o.amt_nmv_before_return
     , o.qty_items_ordered
    --  , o.qty_items_sold
     , o.amt_nmv_anticipated
     , o.amt_pc_2_reported_anticipated
from {{ ref('fct_order') }} o
--
left join dim_ga_sessions dim on o.order_date = dim.event_date and o.session_id = dim.session_id
left join dim_customer cust   on o.ga_customer_id = cust.ga_customer_id
left join cust_data  club on o.hyb_customer_id = club.webshop_customer_id and o.order_date = club.report_date
left join first_cohort fc	  on o.ga_customer_id = fc.ga_customer_id
--
where o.order_date between date( {{ start_date }} ) and date( {{ end_date }} )
and not o.is_cancelled
and not o.is_return_only
)


-- get attribution events
, attributions as (
select event_date
	 , session_id
	 , user_id
	 , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
	 , event_name
	 , event_timestamp_utc
	 --
	 , event_traffic_campaign
	 , event_traffic_source
     , event_traffic_medium
     , event_traffic_content
	 --
	 , event_traffic_campaign_w_excl
	 , event_traffic_source_w_excl
     , event_traffic_medium_w_excl
     , event_traffic_content_w_excl
	 --
	 , event_traffic_campaign_attributed
	 , event_traffic_source_attributed
	 , event_traffic_medium_attributed
	 , event_traffic_content_attributed
	 --
	 , event_traffic_campaign_attributed_w_excl
	 , event_traffic_source_attributed_w_excl
	 , event_traffic_medium_attributed_w_excl
	 , event_traffic_content_attributed_w_excl
	 --
     , is_direct
	 , is_exclusion_source
	 , is_direct_or_exclusion_source
	 --
	 , try(cast(days_since_previous_nondirect as bigint)) as days_since_previous_nondirect
	 , try(cast(days_since_previous_nondirect_or_excl as bigint)) as days_since_previous_nondirect_or_excl
	 --
     , cast(sum(count_addtocarts) as double) as count_addtocarts
     , cast(sum(count_addtowishlists) as double) as count_addtowishlists
     , cast(sum(count_productclicks) as double) as count_productclicks
     , coalesce(sum(count_addtocarts),0) + coalesce(sum(count_addtowishlists),0) as count_addto_events
	 --
	 -- calculate the session value
     , cast(coalesce(sum(count_productclicks),0) * 1 + coalesce(sum(count_addtowishlists),0) * 10 + coalesce(sum(count_addtocarts),0) * 20 as double) as session_value
	 --
from {{ ref('dt_attribution_events_final') }}
where event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )
and user_id is not null
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23,24,25,26,27
)

-- Now join on the attributions, with key user id together with condition that the touch must happen before the order timestamp
-- We join 13 days back in time
, base_w_attribution as (
select *
	 --
	 -- with a ga visit flag
	 , coalesce(sum(case when session_id is not null then 1 end) over w1, 0) > 0 as with_ga_visit
	 --
	 -- count the total number of attribution touches
	 , cast(count(*) over w1 as double) as count_touches
	 --
	 -- count the descending touch rank (needed to be able to identify last touch attribution)
	 , cast(row_number() over w2 as bigint) as touch_rk_desc
	 --
	 -- sesssion value sum for the full period of the attribution
	 , sum(coalesce(session_value,0)) over w1 as session_value_total
	 --
	 -- rank the order attribution rows - needed for the grouping in the next step to help with deduplication of the measures
	 , cast(row_number() over w3 as bigint) as order_row_rk
from (
	  select o.*
      	   , a.*
      from base o
      left join	
	  	   attributions a 
	  on o.ga_customer_id = a.user_id 
	  and a.event_timestamp_utc between date_add('day', -13, o.order_timestamp_utc) and o.order_timestamp_utc -- oxclude all touchpoints outside the 0 to 13 days window, to the touchpoint timestamp
	 )
window w1 as (partition by order_code)
	 , w2 as (partition by order_code order by event_timestamp_utc desc)
	 , w3 as (partition by order_code order by event_timestamp_utc asc)
)


-- final table
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , *
	 -- calculate order tracking status dimension
	 , case when ga_order_tracked = true  and with_ga_visit = true  then 'Traffic and Order Tracking'
	 		when ga_order_tracked = true  and with_ga_visit = false then 'Order Tracking'
	 		when ga_order_tracked = false and with_ga_visit = true  then 'Traffic Tracking'
	 		else  'No Tracking'
	   end as order_tracking_status
	 --
	 --
	 -- Calculate Last Touch Attribution Metrics
	 	-- Anticipated NMV
	 , cast(sum(case when touch_rk_desc = 1 then amt_nmv_anticipated end) over w1 as double) as amt_nmv_anticipated_attributed_lt
	 	-- Anticipated PC2 - Reported
	 , cast(sum(case when touch_rk_desc = 1 then amt_pc_2_reported_anticipated end) over w1 as double) as amt_pc_2_reported_anticipated_attributed_lt
	 	-- Number of Orders
	 , cast(sum(case when touch_rk_desc = 1 then 1 end) over w1 as double) as count_orders_attributed_lt
	 	-- Number of Ordered Items
	 , cast(sum(case when touch_rk_desc = 1 then qty_items_ordered end) over w1 as double) as count_items_ordered_attributed_lt
	 --
	 --
	 -- Calculate Session Value Attribution Metrics
	 	-- Anticipated NMV
	 , cast(sum(case when session_value_total = 0 then amt_nmv_anticipated / count_touches
      				 when session_value_total > 0 then session_value / session_value_total * amt_nmv_anticipated
       	   	    end) 
		   over w1 as double) as amt_nmv_anticipated_attributed_sv
	 	-- Anticipated PC2 - Reported
	 , cast(sum(case when session_value_total = 0 then amt_pc_2_reported_anticipated / count_touches
      		    	 when session_value_total > 0 then session_value / session_value_total * amt_pc_2_reported_anticipated
       	   	    end) 
		   over w1 as double) as amt_pc_2_reported_anticipated_attributed_sv
	 	-- Number of Orders
	 , cast(sum(case when session_value_total = 0 then cast(1 as double) / count_touches
      				 when session_value_total > 0 then session_value / session_value_total * 1
       	   		end) over w1 
			as double) as count_orders_attributed_sv
	 	-- Number of Ordered Items
	 , cast(sum(case when session_value_total = 0 then qty_items_ordered / count_touches
      				 when session_value_total > 0 then session_value / session_value_total * qty_items_ordered
       	   		end) over w1 
			as double) as count_items_ordered_attributed_sv
	 --
	 --
	 -- Calculate UTC Dimensions based on a 7-day campaign timeout period
	 	-- Attributed
	 , case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_campaign_attributed, event_traffic_campaign)
            else event_traffic_campaign
       end as event_traffic_campaign_attr_7d
	   --
	 , case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_source_attributed, event_traffic_source)
            else event_traffic_source
       end as event_traffic_source_attr_7d
	   --
	 , case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_medium_attributed, event_traffic_medium)
            else event_traffic_medium
       end as event_traffic_medium_attr_7d
	   --
	 , case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_content_attributed, event_traffic_content)
            else event_traffic_content
       end as event_traffic_content_attr_7d
	  	--
	 	-- Attributed with Exclusion
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 7 then
            	case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
              		 else coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign)
              	end
            else event_traffic_campaign_w_excl
       end as event_traffic_campaign_attr_excl_7d
	   --
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 7 then
       			case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
       			 	 else coalesce(event_traffic_source_attributed_w_excl, event_traffic_source)
       			end
       	    else event_traffic_source_w_excl
       end as event_traffic_source_attr_excl_7d
	   --
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 7 then
       			case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
       			 	 else coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium)
       			end
       	   	else event_traffic_medium_w_excl
       end as event_traffic_medium_attr_excl_7d
	   --
       -- extra line of logic
       -- for exclusion campaings that don't have content - needed because we recode exclusion journeys as direct in the events_final table
       -- this only affects campaigns within 7 days from previous non direct, non exclusion and where the source is recoded to direct already but the campaign is not direct
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 7 then
       			case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
					 when coalesce(event_traffic_content_attributed_w_excl, event_traffic_content) = 'direct' and coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign) != 'direct' then null
       			 	 else coalesce(event_traffic_content_attributed_w_excl, event_traffic_content)
       			end
       	   	else event_traffic_content_w_excl
       end as event_traffic_content_attr_excl_7d
	 --
	 --
	 -- Calculate UTC Dimensions based on a 1-day campaign timeout period
	  	-- Attributed
	 , case when is_direct = true and days_since_previous_nondirect < 1 then coalesce(event_traffic_campaign_attributed, event_traffic_campaign)
            else event_traffic_campaign
       end as event_traffic_campaign_attr_1d
	   -- 
	 , case when is_direct = true and days_since_previous_nondirect < 1 then coalesce(event_traffic_source_attributed, event_traffic_source)
            else event_traffic_source
       end as event_traffic_source_attr_1d
	   --	 
	 , case when is_direct = true and days_since_previous_nondirect < 1 then coalesce(event_traffic_medium_attributed, event_traffic_medium)
            else event_traffic_medium
       end as event_traffic_medium_attr_1d
	   --	 
	 , case when is_direct = true and days_since_previous_nondirect < 1 then coalesce(event_traffic_content_attributed, event_traffic_content)
            else event_traffic_content
       end as event_traffic_content_attr_1d
	  	--
	 	-- Attributed with Exclusion
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 1 then
            	case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
              		 else coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign)
              	end	
            else event_traffic_campaign_w_excl
       end as event_traffic_campaign_attr_excl_1d
	   --
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 1 then
       			case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
       			 	 else coalesce(event_traffic_source_attributed_w_excl, event_traffic_source)
       			end
       	    else event_traffic_source_w_excl
       end as event_traffic_source_attr_excl_1d
	   --
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 1 then
       			case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
       			 	 else coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium)
       			end
       	   	else event_traffic_medium_w_excl
       end as event_traffic_medium_attr_excl_1d
	   --
       -- extra line of logic
       -- for exclusion campaings that don't have content - needed because we recode exclusion journeys as direct in the events_final table
       -- this only affects campaigns within 1 days from previous non direct, non exclusion and where the source is recoded to direct already but the campaign is not direct
	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 1 then
       			case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
					 when coalesce(event_traffic_content_attributed_w_excl, event_traffic_content) = 'direct' and coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign) != 'direct' then null
       			 	 else coalesce(event_traffic_content_attributed_w_excl, event_traffic_content)
       			end
       	   	else event_traffic_content_w_excl
       end as event_traffic_content_attr_excl_1d
	 --
	 --
from base_w_attribution
window w1 as (partition by order_code, order_row_rk)
