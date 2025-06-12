{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["level3","many"],
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


{% set start_date = "'2025-06-03'" %}
{% set end_date = "'2025-06-03'" %}


     -- for attribution processing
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
	   	   end
		  ) as user_club
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)

/*
select user_club
	 , case when user_club = 'status_group_basic' then 'basic'
	 		when user_club = 'status_group_10' then 'silver'
			when user_club = 'status_group_20' then 'gold'
			when user_club = 'status_group_30' then 'diamond'
	   end as user_club2
from dim_ga_sessions
group by 1
order by 1
*/

-- get customer dimensions from backend data
, dim_customer as (
select ga_customer_id
     , max(customer_gender) as customer_gender
	 , max(customer_subchannel_mapped) as customer_registration_channel
from {{ source('dat_core', 'dim_customer') }}
group by 1
)


-- get customer vip status 
, vip_status as (
select hyb_customer_id
     , cast(valid_from as timestamp(6)) as valid_from_utc
     , cast(valid_to as timestamp(6)) as valid_to_utc
	 , vip_status
from {{ source('dat_core', 'dim_customer_vip_status_hist') }}
-- where date(valid_from) between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- get excluded journeys
, excluded_journeys as (
select array_join( array_agg( lower(campaign_id) order by campaign_id), '|') as excluded_journeys_list
from {{ source('dmd_mrt_marketing', 'dim_journeys') }}
where exclude_from_revenue_attribution = true
)


-- get first order timestamp per customer - STILL NEEDS TO BE JOINED TO THE ORDER DATA
, first_cohort as (
select ga_customer_id
     , cast( at_timezone( with_timezone( min(cohort_timestamp), 'Europe/Berlin'), 'UTC') as timestamp (6)) as cohort_timestamp_utc
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and ga_customer_id is not null
group by 1
)


-- get order data
-- , base as (
select o.order_date
     , o.order_timestamp_utc
     , o.order_code
     , o.hyb_customer_id
     , o.ga_customer_id
     , cust.customer_gender
	 , cust.customer_registration_channel
     , club.vip_status as customer_club
	 , dim.user_club
     , o.session_id as order_session_id
     , o.country_code_backend as customer_country_code
     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.application_environment, o.application_environment_backend) as order_application_environment
     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.device_category, replace(o.device_backend,'phone','mobile')) as device_category
     , o.is_tracked as ga_order_tracked
     , o.amt_pc_2_reported
     , o.amt_nmv
     , o.amt_nmv_before_return
     , o.qty_items_ordered
     , o.qty_items_sold
     , o.amt_nmv_anticipated
     , o.amt_pc_2_reported_anticipated
from {{ ref('fct_order') }} o
--
left join dim_ga_sessions dim on o.order_date = dim.event_date and o.session_id = dim.session_id
left join dim_customer cust   on o.ga_customer_id = cust.ga_customer_id
left join vip_status club	  on o.hyb_customer_id = club.hyb_customer_id and o.order_timestamp_utc between club.valid_from_utc and club.valid_to_utc
--
where o.order_date between date( {{ start_date }} ) and date( {{ end_date }} )
and not o.is_cancelled
and not o.is_return_only

and o.hyb_customer_id = '91831766-462338'
)


-- CHECK IF THIS AGGREGATION IS NEEDED - MAYBE THE COUNTS ARE ALREADY PREPARED AND WE JUST NEED TO PULL THE ROWS OF DATA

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
     , cast(coalesce(sum(count_productclicks),0) * 1 + coalesce(sum(count_addtowishlists),0) * 10 + coalesce(sum(count_addtocarts),0) * 20 as bigint) as session_value_v2 -- to deprecate
     , cast(coalesce(sum(count_productclicks),0) * 1 + coalesce(sum(count_addtowishlists),0) * 10 + coalesce(sum(count_addtocarts),0) * 20 as double) as session_value
	 --
from {{ ref('dt_attribution_events_final') }}
where event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )
and user_id is not null
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14,15,16,17,18,19,20,21,22,23
)

-- Now join on the attributions, with key user id together with condition that the touch must happen before the order timestamp
-- We join 15 days back in time, but this is just to have a little buffer - later on the 7d and 14d windows will be created
-- Finally, we add some calculations for session value calculations, and days before transactions
, base_w_attribution as (
select *
--      , coalesce(count_productclicks,0) * 1 + coalesce(count_addtowishlists,0) * 10 + coalesce(count_addtocarts,0) * 20 as session_value_v2
--      , date_diff('day', date(event_timestamp_utc), order_date) as days_before_transaction
--      , date_diff('day', date(event_timestamp_utc), order_date) <= 6  as attribution_window_7d
     , date_diff('day', date(event_timestamp_utc), order_date) <= 13  as attribution_window_14d -- to deprecate
from (
	  select o.*
      	   , a.*
     	--    , cast(coalesce(a.count_productclicks,0) * 1 + coalesce(a.count_addtowishlists,0) * 10 + coalesce(a.count_addtocarts,0) * 20 as bigint) as session_value_v2
     	   , cast(date_diff('day', date(a.event_timestamp_utc), o.order_date) as bigint) as days_before_transaction
		   , a.event_timestamp_utc as event_timestamp_utc_a
      from base o
      left join	
	  	   attributions a 
	  on o.ga_customer_id = a.user_id 
	  and a.event_timestamp_utc between date_add('day', -15, o.order_timestamp_utc) and o.order_timestamp_utc
	 )
-- where date_diff('day', date(event_timestamp_utc), order_date) <= 13 --14 days
where days_before_transaction <= 13 -- 14 days
)


-- select session_id from base_w_attribution where order_code = '2137670291' group by 1

select session_id from base_w_attribution where order_code = '2137670261' group by 1

/*
select distinct
	   order_date
	 , order_code
	 , event_date
	 , session_id
	 , event_timestamp_utc_a
	 , days_before_transaction
	 , days_before_transaction < 7 as is_7d
	 , is_direct
	 , event_timestamp_utc
	 , event_traffic_campaign
	 , event_traffic_campaign_attributed_w_excl
	--  , event_traffic_campaign_attr_excl_src
	--  , amt_nmv_anticipated_attributed_lt
	--  , amt_nmv_anticipated_attributed_sv
from base_w_attribution
where order_code = '2137670291'
-- group by 1,2,3,4,5,6,7,8,9,10
order by order_date, order_code, event_timestamp_utc_a desc
*/

-- Final base 1) add some additional dimension calculations; 2) format all columns to schema
, base_final as (
select order_date
	 , order_timestamp_utc
	 , order_code
	 , hyb_customer_id
	 , ga_customer_id
	 , customer_country_code
	 , customer_gender
     , customer_club
	 --
	 , event_date
	 , event_timestamp_utc
	 , event_name
	 , application_environment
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
	 , event_traffic_campaign_attributed_w_excl
	 , event_traffic_source_attributed_w_excl
	 , event_traffic_medium_attributed_w_excl
	 , event_traffic_content_attributed_w_excl
	 --
	 , is_direct
	 , is_exclusion_source
	 , is_direct_or_exclusion_source
	 --
	 , days_since_previous_nondirect
	 , days_since_previous_nondirect_or_excl
	 --
	 --
	 , amt_pc_2_reported
	 , amt_nmv
	 , amt_nmv_before_return
	 , qty_items_ordered
	 , amt_nmv_anticipated
	 , amt_pc_2_reported_anticipated
	 --
	--  , ga_order_timestamp
	--  , ga_order_session_id
	--  , transaction_applicationenvironment
	--  , transcation_device_category
	--  , session_id
	--  , event_traffic_source_attributed
	--  , event_traffic_campaign_attributed
	--  , event_traffic_medium_attributed
	 --
	 , count_addtocarts
	 , count_addtowishlists
	 , count_productclicks
	 , count_addto_events
	 , session_value_v2 -- to deprecate
	 , session_value
	 , days_before_transaction

	--  , attribution_window_7d
	 , attribution_window_14d -- to deprecate
	 --
	 -- Count the total number of touches within the 7d and 14d periods
	--  , sum(case when attribution_window_7d then 1 end) over (partition by order_code) as touches_7d
	 , sum(case when attribution_window_14d then 1 end) over (partition by order_code) as touches_14d -- to deprecate
	 , cast(count(*) over (partition by order_code) as double) as count_touches



	 --
	 -- Count the ascening/descending touch rank for 7d (needed to be able to identify last and first touch)
	--  , case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp_utc asc) end as touch_7d_rk_desc
	--  , case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp_utc desc) end as touch_7d_rk_asc
	 --
	 -- Count the ascening/descending touch rank for 14d (needed to be able to identify last and first touch)
	--  , case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp_utc asc) end as touch_14d_rk_desc
	 , case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp_utc desc) end as touch_14d_rk_asc -- to deprecate
	 , row_number() over (partition by order_code, attribution_window_14d order by event_timestamp_utc desc) as touch_14d_rk_desc -- to deprecate

	 , row_number() over (partition by order_code order by event_timestamp_utc desc) as touch_rk_desc



	 --
	 -- Count the total number of A2* Events within the 7d and 14 d periods
	--  , cast(sum(case when attribution_window_7d then count_addto_events end) over (partition by order_code) as double) as addto_events_7d
	--  , cast(sum(case when attribution_window_14d then count_addto_events end) over (partition by order_code) as double) as addto_events_14d
	--  , sum(count_addto_events) over (partition by order_code)  as addto_events_14d --
	 --
	 -- sesssion value sum within 7d and 14d
	--  , cast(sum(case when attribution_window_7d then session_value_v2 end) over (partition by order_code) as bigint) as sessionvalue_v2_7d
	--  , cast(sum(case when attribution_window_14d then session_value_v2 end) over (partition by order_code) as bigint) as sessionvalue_v2_14d
	 , sum(session_value_v2) over (partition by order_code)  as sessionvalue_v2_14d -- to deprecate

	 , sum(session_value) over (partition by order_code)  as session_value_total
	 --
	 -- count total nbr of rows per order code
	 , count(*) over (partition by order_code) as order_rows -- to deprecate ??
	 , row_number() over (partition by order_code order by event_timestamp_utc asc) as order_row_rk -- ?? -- needed for the grouping in the next step to help with deduplication of the measures
	 --
	 -- count total nbr of rows with a ga user_id
	 , sum(case when session_id is not null then 1 end) over (partition by order_code) as order_rows_with_sessionid -- to deprecate ?? -- used to be used to calculate with_ga_visit in Looker

	 -- with a ga visit flag
	 , coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 as with_ga_visit
	 --
	 -- tracked order in ga flag
	 , ga_order_tracked
	 --
	 -- calculate order tracking status dimension
	  , case when ga_order_tracked = true and coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Traffic and Order Tracking'
	  		 when ga_order_tracked = true and not coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Order Tracking'
	  		 when ga_order_tracked = true and coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Traffic Tracking'
	  		 else  'No Tracking'
	    end as order_tracking_status


	 --
	 -- Create the channel grouping.
	 -- We need to do three new variables where the logic is the same:
	 -- One for normal traffic
	 -- One for the attribution
	 -- One for the attribution excl. sources
	 --
	 -- normal traffic
	--  , case when (event_traffic_source = '(direct)' and event_traffic_medium = '(not set)') or event_traffic_medium in ('(none)','direct','organic') then 'Direct & Organic'
    --         when event_traffic_medium in ('email', 'e-mail', 'e_main', 'e mail') or event_traffic_source in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
    --         when event_traffic_medium in ('push-notification', 'in-app-message') then 'Push & In-APP notification'
    --         when regexp_like(event_traffic_source, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') and regexp_like(event_traffic_medium, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
    --         when event_traffic_medium = 'global_social' then 'Paid social'
    --         when event_traffic_medium = 'global_display' then 'Retargeting'
    --         when event_traffic_medium = 'pdp_share' or event_traffic_source = 'invitation' then 'Viral'
    --         when regexp_like(event_traffic_medium, '^(affiliate|affiliatesl)$') then 'Affiliates'
    --         when event_traffic_medium = 'referral' then 'Referral'
    --         when regexp_like(event_traffic_source, '^(google|bing)$') and regexp_like(event_traffic_medium, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
    --         else 'other'
	--    end as channel_grouping
	 --
	 -- extract the country for campaigns that have country index
	 /*
	 , case when substring(event_traffic_campaign, 3, 1) = ':' then upper(split(event_traffic_campaign,':')[1]) end as event_traffic_country
	 -- extract the crm journey
	 , try(split(event_traffic_campaign,':')[5]) as event_traffic_crm_journey
	 -- group the crm journey - when null fill in with the raw crm journey
	 , coalesce(try(split( try(split(event_traffic_campaign,':')[5]), '_')[1]), try(split(event_traffic_campaign,':')[5])) as event_traffic_crm_journey_grouped
	 */
	 --
	 -- channel grouping attribution
	--  , case when (event_traffic_source_attributed = '(direct)' and event_traffic_medium_attributed = '(not set)') or event_traffic_medium_attributed in ('(none)','direct','organic') then 'Direct & Organic'
    --         when event_traffic_medium_attributed in ('email', 'e-mail', 'e_main', 'e mail') or event_traffic_source_attributed in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
    --         when event_traffic_medium_attributed in ('push-notification', 'in-app-message') then 'Push & In-APP notification'
    --         when regexp_like(event_traffic_source_attributed, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') and regexp_like(event_traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
    --         when event_traffic_medium_attributed = 'global_social' then 'Paid social'
    --         when event_traffic_medium_attributed = 'global_display' then 'Retargeting'
    --         when event_traffic_medium_attributed = 'pdp_share' or event_traffic_source_attributed = 'invitation' then 'Viral'
    --         when regexp_like(event_traffic_medium_attributed, '^(affiliate|affiliatesl)$') then 'Affiliates'
    --         when event_traffic_medium_attributed = 'referral' then 'Referral'
    --         when regexp_like(event_traffic_source_attributed, '^(google|bing)$') and regexp_like(event_traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
    --         else 'other'
	--    end as channel_grouping_attributed
	 --
	 -- extract the country for campaigns that have country index
	--  , case when substring(event_traffic_campaign_attributed, 3, 1) = ':' then upper(split(event_traffic_campaign_attributed,':')[1]) end as event_traffic_country_attributed
	 -- extract the crm journey
	--  , try(split(event_traffic_campaign_attributed,':')[5]) as event_traffic_crm_journey_attributed
	 -- group the crm journey - when null fill in with the raw crm journey
	--  , coalesce(try(split( try(split(event_traffic_campaign_attributed,':')[5]), '_')[1]), try(split(event_traffic_campaign_attributed,':')[5])) as event_traffic_crm_journey_attributed_grouped
	 --
	 -- channel grouping attribution excl. sources
	--  , case when (event_traffic_source_attributed_w_excl = '(direct)' and event_traffic_medium_attributed_w_excl = '(not set)') or event_traffic_medium_attributed_w_excl in ('(none)','direct','organic') then 'Direct & Organic'
    --         when event_traffic_medium_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail') or event_traffic_source_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
    --         when event_traffic_medium_attributed_w_excl in ('push-notification','in-app-message') then 'Push & In-APP notification'
    --         when regexp_like(event_traffic_source_attributed_w_excl, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') and regexp_like(event_traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
    --         when event_traffic_medium_attributed_w_excl = 'global_social' then 'Paid social'
    --         when event_traffic_medium_attributed_w_excl = 'global_display' then 'Retargeting'
    --         when event_traffic_medium_attributed_w_excl = 'pdp_share' or event_traffic_source_attributed_w_excl = 'invitation' then 'Viral' 
    --         when regexp_like(event_traffic_medium_attributed_w_excl, '^(affiliate|affiliatesl)$') then 'Affiliates'
    --         when event_traffic_medium_attributed_w_excl = 'referral' then 'Referral'
    --         when regexp_like(event_traffic_source_attributed_w_excl, '^(google|bing)$') and regexp_like(event_traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
    --         else 'other'
	--    end as channel_grouping_attributed_w_excl
	 --
	 -- extract the country for campaigns that have country index
	 /*
	 , case when substring(event_traffic_campaign_attributed_w_excl, 3, 1) = ':' then upper(split(event_traffic_campaign_attributed_w_excl,':')[1]) end as event_traffic_country_attributed_w_excl
	 -- extract the crm journey
	 , try(split(event_traffic_campaign_attributed_w_excl,':')[5]) as event_traffic_crm_journey_attributed_w_excl
	 -- group by crm journey - when null fill in with the raw crm journey
	 , coalesce(try(split( try(split(event_traffic_campaign_attributed_w_excl,':')[5]), '_')[1]), try(split(event_traffic_campaign_attributed_w_excl,':')[5])) as event_traffic_crm_journey_attributed_w_excl_grouped
	 */

from base_w_attribution
)

/*
select * 
from base_final 
-- where order_code in ('2137670251','2137670262','2137670291','2137670333')
-- where order_rows = 1
where sessionvalue_v2_14d = 0
order by order_date, order_code, event_timestamp_utc
*/

/*
select * 
from base_final
order by count_touches
*/





, tst as (
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , *

     	-- calculate 14D metrics for the different attribution models
	    -- Anticipated NMV
     , cast(
			sum(case when order_rows = 1 then amt_nmv_anticipated -- orders with one touch point
     				 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then amt_nmv_anticipated -- ???
     				 when touch_14d_rk_asc = 1 and attribution_window_14d = true then amt_nmv_anticipated -- old syntax last touch
     				--  when touch_14d_rk_desc = 1 and attribution_window_14d = true then amt_nmv_anticipated -- new syntax last touch -- WITH THE NEW 14D MODEL THIS SHOULD ALSO WORK FOR ORDER_ROWS = 1 MAYBE???
      	   		end) over w
			as double) as amt_nmv_anticipated_attributed_last_sum_14d
        --
     , cast(
			sum(case when order_rows = 1 then amt_nmv_anticipated
      				 when coalesce(touches_14d, 0) = 0 and order_row_rk = 1 then amt_nmv_anticipated
      				 when sessionvalue_v2_14d = 0 and attribution_window_14d = true then amt_nmv_anticipated / touches_14d
      				 when sessionvalue_v2_14d > 0 and attribution_window_14d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_14d as double) * amt_nmv_anticipated
       	   		end) over w
			as double) as amt_nmv_anticipated_attributed_sum_sessionvalue_v2_14d


	 , sum(case when touch_rk_desc = 1 then amt_nmv_anticipated end) over w as amt_nmv_anticipated_attributed_lt
	 , sum(case when session_value_total = 0 then amt_nmv_anticipated / count_touches
      			when session_value_total > 0 then session_value / session_value_total * amt_nmv_anticipated
       	   end) over w as amt_nmv_anticipated_attributed_sv


	 	--
     	-- Anticipated PC2 - Reported
     , cast(
			sum(case when order_rows = 1 then amt_pc_2_reported_anticipated
			   		 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then amt_pc_2_reported_anticipated
			    	 when touch_14d_rk_asc = 1 and attribution_window_14d = true then amt_pc_2_reported_anticipated
      	   		end) over w
			as double) as amt_pc_2_reported_anticipated_attributed_last_sum_14d
     	--
     , cast(
			sum(case when order_rows = 1 then amt_pc_2_reported_anticipated
			    	 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then amt_pc_2_reported_anticipated
			    	 when sessionvalue_v2_14d = 0 and attribution_window_14d = true then amt_pc_2_reported_anticipated / touches_14d
			    	 when sessionvalue_v2_14d > 0 and attribution_window_14d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_14d as double) * amt_pc_2_reported_anticipated
      	   		end)  over w
			as double) as amt_pc_2_reported_anticipated_attributed_sessionvalue_v2_14d


	 , sum(case when touch_rk_desc = 1 then amt_pc_2_reported_anticipated end) over w as amt_pc_2_reported_anticipated_attributed_lt
	 , sum(case when session_value_total = 0 then amt_pc_2_reported_anticipated / count_touches
      			when session_value_total > 0 then session_value / session_value_total * amt_pc_2_reported_anticipated
       	   end) over w as amt_pc_2_reported_anticipated_attributed_sv
     	--



     	-- Number of orders
     , cast(
			sum(case when order_rows = 1 then 1
					 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then 1
					 when touch_14d_rk_asc = 1 and attribution_window_14d = true then 1
      			end)  over w
			as double) as order_quantity_attributed_last_sum_14d
     	--
     , cast(
			sum(case when order_rows = 1 then 1
		        	 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then 1
		        	 when coalesce(touches_14d,0) = 0 and sessionvalue_v2_14d = 0 then cast(1 as double) / order_rows
		        	 when sessionvalue_v2_14d = 0 and attribution_window_14d = true then cast(1 as double) / touches_14d
		        	 when sessionvalue_v2_14d > 0 and attribution_window_14d = true then cast(session_value_v2 as double) / cast(sessionvalue_v2_14d as double) * 1
       	        end) over w
		    as double) as order_quantity_attributed_sum_sessionvalue_v2_14d


	 , sum(case when touch_rk_desc = 1 then 1 end) over w as orders_attributed_lt
	 , sum(case when session_value_total = 0 then cast(1 as double) / count_touches
      			when session_value_total > 0 then session_value / session_value_total * 1
       	   end) over w as orders_attributed_sv



     	-- Number of items
     , cast(
			sum(case when order_rows = 1 then qty_items_ordered
			    	 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then qty_items_ordered
			    	 when touch_14d_rk_asc = 1 and attribution_window_14d = true then qty_items_ordered
      	   		end)  over w
		   as double) as order_items_attributed_last_14d
     	--
     , cast(sum(case when order_rows = 1 then qty_items_ordered
		        	 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then qty_items_ordered
		        	 when sessionvalue_v2_14d = 0 and attribution_window_14d = true then qty_items_ordered / touches_14d
		        	 when sessionvalue_v2_14d > 0 and attribution_window_14d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_14d as double) * qty_items_ordered
      	        end) over w
			as double) as order_items_attributed_sessionvalue_v2_14d


	 , sum(case when touch_rk_desc = 1 then qty_items_ordered end) over w as count_items_ordered_attributed_lt
	 , sum(case when session_value_total = 0 then qty_items_ordered / count_touches
      			when session_value_total > 0 then session_value / session_value_total * qty_items_ordered
       	   end) over w as count_items_ordered_attributed_sv




	   -- THE EXCLUSION LIST DOESN'T MAKE SENSE OUTSITE OF THE CAMPAIGN PARAMETER -- HOW DO WE DO THE REST ???
	   -- THE BELOW DIMESIONS ARE CONSIDERING '7-DAY' CAMPAIGN TIMEOUT - THEN THEY ARE OVERWRITTEN AGAIN IN LOOKER 
	   		-- HOW DO WE WANT TO HANDLE THIS? 
			-- SHOULD WE BUILD THESE IN TWO SEPARATE REPORTING TABLES? 

	   -- calculate 14D UTM dimensions 
       -- with exclusions
     , case when coalesce(touches_14d,0) = 0 then 'No tracking data'
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
              		case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign),'(?i)bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') then 'direct'
              		 	 else coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign)
              		end
              	   else event_traffic_campaign
              end
            else 'Outside attribution window'
       end as event_traffic_campaign_attr_excl_src_14d


	 , case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
            	case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
              		 else coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign)
              	end
            else event_traffic_campaign
       end as event_traffic_campaign_attr_excl_src

	 , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 7 then
            	case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
              		 else coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign)
              	end
            else event_traffic_campaign_w_excl
       end as event_traffic_campaign_attr_excl_src_new--_7d

	--  , case when is_direct_or_exclusion_source = true and days_since_previous_nondirect_or_excl < 1 then
    --         	case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
    --           		 else coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign)
    --           	end	
    --         else event_traffic_campaign_w_excl
    --    end as event_traffic_campaign_attr_excl_src_new_1d

/*
       --
       --

     , case when coalesce(touches_14d,0) = 0 then 'No tracking data'
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
              		case when regexp_like(coalesce(event_traffic_source_attributed_w_excl, event_traffic_source),'(?i)bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') then 'direct'
              		 	 else coalesce(event_traffic_source_attributed_w_excl, event_traffic_source)
              		end
              	   else event_traffic_source
              end
            else 'Outside attribution window'
       end as event_traffic_source_attr_excl_src_14d


	 , case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
       			case when regexp_like(coalesce(event_traffic_source_attributed_w_excl, event_traffic_source), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
       			 	 else coalesce(event_traffic_source_attributed_w_excl, event_traffic_source)
       			end
       	    else event_traffic_source
       end as event_traffic_source_attr_excl_src





       --
       --
     , case when coalesce(touches_14d,0) = 0 then 'No tracking data'
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
              		case when regexp_like(coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium),'(?i)bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') then 'direct'
              		 	 else coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium)
              		end
              	   else event_traffic_medium
              end
            else 'Outside attribution window'
       end as event_traffic_medium_attr_excl_src_14d

	 
	 , case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
       			case when regexp_like(coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
       			 	 else coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium)
       			end
       	   	else event_traffic_medium
       end as event_traffic_medium_attr_excl_src



	 , case when coalesce(touches_14d,0) = 0 then 'No tracking data'
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
              		case when regexp_like(coalesce(event_traffic_content_attributed_w_excl, event_traffic_content),'(?i)bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') then 'direct'
              		 	 else coalesce(event_traffic_content_attributed_w_excl, event_traffic_content)
              		end
              	   else event_traffic_content
              end
            else 'Outside attribution window'
       end as event_traffic_content_attr_excl_src_14d

	 , case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
       			case when regexp_like(coalesce(event_traffic_content_attributed_w_excl, event_traffic_content), (select excluded_journeys_list from excluded_journeys) ) then 'direct'
       			 	 else coalesce(event_traffic_content_attributed_w_excl, event_traffic_content)
       			end
       	   	else event_traffic_content
       end as event_traffic_content_attr_excl_src
*/
from base_final

-- where order_code in ('2137670251','2137670262','2137670291','2137670333',
-- 					 '2137670307', -- order_rows = 1
-- 					 '2137670341' -- session_value_v2_14d = 0
-- 					)
-- where order_code = '2137670291'

window w as (partition by order_code, order_row_rk)
	 , w1 as (partition by order_code)

-- order by order_date, order_code, event_timestamp_utc
)

select distinct session_id from (
select distinct
	   order_date
	 , order_code
	 , event_date
	 , days_since_previous_nondirect
	 , days_since_previous_nondirect_or_excl
	 , is_direct
	 , is_exclusion_source
	 , is_direct_or_exclusion_source
	 , event_timestamp_utc
	 , event_traffic_campaign
	 , event_traffic_campaign_w_excl
	 , event_traffic_campaign_attributed_w_excl
	 , event_traffic_campaign_attr_excl_src
	 , event_traffic_campaign_attr_excl_src_new
	 , amt_nmv_anticipated_attributed_lt
	 , amt_nmv_anticipated_attributed_sv
from tst
-- where not is_direct and is_exclusion_source --and days_since_previous_nondirect_or_excl < 7
-- where order_code = '2137670291' -- no previous non direct, non exclusion within 7 days from the last touch point
where order_code = '2137670261' -- mix of previous direct and previous campaigns (non exclusion) with 7 days from last touch point
order by order_date, order_code, event_timestamp_utc desc
)