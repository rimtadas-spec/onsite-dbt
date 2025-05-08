{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["level3","many"],
    )
}}


with dim_ga_sessions as (
select event_date
     , session_id
     , case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end as application_environment
     , device_category
from {{ ref('dim_ga_sessions') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-01-01') and {{var("end_dt_1")}}
{% endif %}
)


-- normalise customer_gender
-- there a few edge cases where the same ga_customer_id has multiple gender values - this step keeps the data clean
-- eg. ga_customer_id = '2bb3db8b8b64f00e20684e164e99ae1c9d5c673e5103639a666b2cab413764c8'
, dim_customer as (
select distinct
       ga_customer_id
     , max(customer_gender) as customer_gender
from {{ source('dat_core', 'dim_customer') }}
group by 1
)


-- get order data
, base as (
select o.order_date
     , o.order_timestamp_utc
     , o.order_code
     , o.hyb_customer_id
     , o.ga_customer_id
     , cust.customer_gender
     , club.status_group as customer_club
     , o.session_id as order_session_id
     , o.country_code_backend as customer_country_code
     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.application_environment, o.application_environment_backend) as order_application_environment
     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.device_category, replace(o.device_backend,'phone','mobile')) as device_category
     , o.is_tracked as ga_order_tracked
     , o.amt_pc_2
     , o.amt_nmv
     , o.amt_nmv_before_return
     , o.qty_items_ordered
     , o.qty_items_sold
     , o.amt_nmv_anticipated
     , o.amt_pc_2_anticipated
from {{ ref('fct_order') }} o
left join dim_ga_sessions dim on o.order_date = dim.event_date and o.session_id = dim.session_id
left join dim_customer cust on o.ga_customer_id = cust.ga_customer_id
left join {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} club on o.order_date = club.report_date and o.hyb_customer_id = club.webshop_customer_id
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    o.order_date between date('2025-01-01') and {{var("end_dt_1")}}
{% endif %}
and not o.is_cancelled
and not o.is_return_only
)


-- get attribution events
, attributions as (
select user_id
	 , session_id
	 , event_date
	 , event_timestamp_utc
	 , event_name
	 , application_environment
	 , event_traffic_source
	 , regexp_replace(event_traffic_campaign,'(?i)%(25)*3a', ':') as event_traffic_campaign
     , event_traffic_medium
     , is_direct
     , days_since_previous_nondirect
     , hours_since_previous_nondirect
     , event_traffic_source_attributed
     , regexp_replace(event_traffic_campaign_attributed, '(?i)%(25)*3a', ':') as event_traffic_campaign_attributed
     , event_traffic_medium_attributed
     , days_since_previous_nondirect_or_excl
     , hours_since_previous_nondirect_or_excl
     , event_traffic_source_attributed_w_excl
     , regexp_replace(event_traffic_campaign_attributed_w_excl, '(?i)%(25)*3a', ':') as event_traffic_campaign_attributed_w_excl
     , event_traffic_medium_attributed_w_excl
     , count_addtocarts
     , count_addtowishlists
     , count_productclicks
     , coalesce(count_addtocarts,0) + coalesce(count_addtowishlists,0) as count_addto_events
from {{ ref('dt_ga_attribution_events_final') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	and event_date between {{var("start_dt_attr_14")}} and {{var("end_dt_1")}}
{% else %}
    and event_date between date_add('day', -14, date('2025-01-01')) and {{var("end_dt_1")}}
{% endif %}
and user_id is not null
)

-- Now join on the attributions, with key user id together with condition that the touch must happen before the order timestamp
-- We join 15 days back in time, but this is just to have a little buffer - later on the 7d and 14d windows will be created
-- Finally, we add some calculations for session value calculations, and days before transactions
, base_w_attribution as (
select 
       *
     , coalesce(count_productclicks,0) * 1 + coalesce(count_addtowishlists,0) * 10 + coalesce(count_addtocarts,0) * 20 as session_value_v2
     , date_diff('day', date(event_timestamp_utc), order_date) as days_before_transaction
     , date_diff('day', date(event_timestamp_utc), order_date) <= 6  as attribution_window_7d
     , date_diff('day', date(event_timestamp_utc), order_date) <= 13  as attribution_window_14d
from (
	  select o.*
      	   , a.session_id
      	   , a.event_date
      	   , a.event_timestamp_utc
      	   , a.event_name
      	   , a.application_environment
      	   , a.event_traffic_source
      	   , a.event_traffic_campaign
      	   , a.event_traffic_medium
      	   , a.is_direct
      	   , a.event_traffic_source_attributed
      	   , a.event_traffic_campaign_attributed
      	   , a.event_traffic_medium_attributed
      	   , a.days_since_previous_nondirect
      	   , a.event_traffic_source_attributed_w_excl
      	   , a.event_traffic_campaign_attributed_w_excl
      	   , a.event_traffic_medium_attributed_w_excl
      	   , a.days_since_previous_nondirect_or_excl
           , a.count_addtocarts
           , a.count_addtowishlists
           , a.count_productclicks
      	   , a.count_addto_events
      from base o
      left join attributions a on o.ga_customer_id = a.user_id and a.event_timestamp_utc between date_add('day', -15, o.order_timestamp_utc) and o.order_timestamp_utc
	 )
)


-- Final base 1) add some additional dimension calculations; 2) format all columns to schema
, base_final as (
select order_code
	 , hyb_customer_id
	 , ga_customer_id
	 , customer_country_code
	 , customer_gender
     , customer_club
	 , order_date
	--  , order_timestamp
	 , order_timestamp_utc
	 , amt_pc_2
	 , amt_nmv
	 , amt_nmv_before_return
	 , cast(qty_items_ordered as double) as qty_items_ordered
	 , amt_nmv_anticipated
	 , amt_pc_2_anticipated
	--  , ga_order_timestamp
	--  , ga_order_session_id
	--  , transaction_applicationenvironment
	--  , transcation_device_category
	 , session_id
	 , event_date
	 , event_timestamp_utc
	 , event_name
	 , application_environment
	 , event_traffic_source
	 , event_traffic_campaign
	 , event_traffic_medium
	 , is_direct
	 , event_traffic_source_attributed
	 , event_traffic_campaign_attributed
	 , event_traffic_medium_attributed
	 , try(cast(days_since_previous_nondirect as bigint)) as days_since_previous_nondirect
	 , event_traffic_source_attributed_w_excl
	 , event_traffic_campaign_attributed_w_excl
	 , event_traffic_medium_attributed_w_excl
	 , try(cast(days_since_previous_nondirect_or_excl as bigint)) as days_since_previous_nondirect_or_excl
	 , cast(count_addtocarts as double) as count_addtocarts
	 , cast(count_addtowishlists as double) as count_addtowishlists
	 , cast(count_productclicks as double) as count_productclicks
	 , cast(count_addto_events as double) as count_addto_events
	 , cast(session_value_v2 as bigint) as session_value_v2
	 , cast(days_before_transaction as bigint) as days_before_transaction
	 , attribution_window_7d
	 , attribution_window_14d
	 --
	 -- Count the total number of touches within the 7d and 14 d periods
	 , sum(case when attribution_window_7d then 1 end) over (partition by order_code) as touches_7d
	 , sum(case when attribution_window_14d then 1 end) over (partition by order_code) as touches_14d
	 --
	 -- Count the ascening/descending touch rank for 7d (needed to be able to identify last and first touch)
	 , case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp_utc asc) end as touch_7d_rk_desc
	 , case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp_utc desc) end as touch_7d_rk_asc
	 --
	 -- Count the ascening/descending touch rank for 14d (needed to be able to identify last and first touch)
	 , case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp_utc asc) end as touch_14d_rk_desc
	 , case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp_utc desc) end as touch_14d_rk_asc
	 --
	 -- Count the total number of A2* Events within the 7d and 14 d periods
	 , cast(sum(case when attribution_window_7d then count_addto_events end) over (partition by order_code) as double) as addto_events_7d
	 , cast(sum(case when attribution_window_14d then count_addto_events end) over (partition by order_code) as double) as addto_events_14d
	 --
	 -- sesssion value sum within 7d and 14d
	 , cast(sum(case when attribution_window_7d then session_value_v2 end) over (partition by order_code) as bigint) as sessionvalue_v2_7d
	 , cast(sum(case when attribution_window_14d then session_value_v2 end) over (partition by order_code) as bigint) as sessionvalue_v2_14d
	 --
	 -- count total nbr of rows per order code
	 , count(*) over (partition by order_code) as order_rows
	 , row_number() over (partition by order_code order by event_timestamp_utc asc) as order_row_rk
	 --
	 -- count total nbr of rows with a ga user_id
	 , sum(case when session_id is not null then 1 end) over (partition by order_code) as order_rows_with_sessionid
	 -- with a ga visit flag
	 , coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 as with_ga_visit
	 --
	 -- tracked order in ga flag
	 , ga_order_tracked
	 --
	 -- calculate order tracking status dimension
	  , case when ga_order_tracked = true and coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Traffic and Order tracking'
	  		 when ga_order_tracked = true and not coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Order tracking'
	  		 when ga_order_tracked = true and coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Traffic tracking'
	  		 else  'No tracking'
	    end as order_tracking_status
	 --
	 -- Create the channel grouping.
	 -- We need to do three new variables where the logic is the same:
	 -- One for normal traffic
	 -- One for the attribution
	 -- One for the attribution excl. sources
	 --
	 -- normal traffic
	 , case when (event_traffic_source = '(direct)' and event_traffic_medium = '(not set)') or event_traffic_medium in ('(none)','direct','organic') then 'Direct & Organic'
            when event_traffic_medium in ('email', 'e-mail', 'e_main', 'e mail') or event_traffic_source in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
            when event_traffic_medium in ('push-notification', 'in-app-message') then 'Push & In-APP notification'
            when regexp_like(event_traffic_source, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') and regexp_like(event_traffic_medium, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
            when event_traffic_medium = 'global_social' then 'Paid social'
            when event_traffic_medium = 'global_display' then 'Retargeting'
            when event_traffic_medium = 'pdp_share' or event_traffic_source = 'invitation' then 'Viral'
            when regexp_like(event_traffic_medium, '^(affiliate|affiliatesl)$') then 'Affiliates'
            when event_traffic_medium = 'referral' then 'Referral'
            when regexp_like(event_traffic_source, '^(google|bing)$') and regexp_like(event_traffic_medium, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
            else 'other'
	   end as channel_grouping
	 --
	 -- extract the country for campaigns that have country index
	 , case when substring(event_traffic_campaign, 3, 1) = ':' then upper(split(event_traffic_campaign,':')[1]) end as event_traffic_country
	 -- extract the crm journey
	 , try(split(event_traffic_campaign,':')[5]) as event_traffic_crm_journey
	 -- group the crm journey - when null fill in with the raw crm journey
	 , coalesce(try(split( try(split(event_traffic_campaign,':')[5]), '_')[1]), try(split(event_traffic_campaign,':')[5])) as event_traffic_crm_journey_grouped
	 --
	 -- channel grouping attribution
	 , case when (event_traffic_source_attributed = '(direct)' and event_traffic_medium_attributed = '(not set)') or event_traffic_medium_attributed in ('(none)','direct','organic') then 'Direct & Organic'
            when event_traffic_medium_attributed in ('email', 'e-mail', 'e_main', 'e mail') or event_traffic_source_attributed in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
            when event_traffic_medium_attributed in ('push-notification', 'in-app-message') then 'Push & In-APP notification'
            when regexp_like(event_traffic_source_attributed, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') and regexp_like(event_traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
            when event_traffic_medium_attributed = 'global_social' then 'Paid social'
            when event_traffic_medium_attributed = 'global_display' then 'Retargeting'
            when event_traffic_medium_attributed = 'pdp_share' or event_traffic_source_attributed = 'invitation' then 'Viral'
            when regexp_like(event_traffic_medium_attributed, '^(affiliate|affiliatesl)$') then 'Affiliates'
            when event_traffic_medium_attributed = 'referral' then 'Referral'
            when regexp_like(event_traffic_source_attributed, '^(google|bing)$') and regexp_like(event_traffic_medium_attributed, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
            else 'other'
	   end as channel_grouping_attributed
	 --
	 -- extract the country for campaigns that have country index
	 , case when substring(event_traffic_campaign_attributed, 3, 1) = ':' then upper(split(event_traffic_campaign_attributed,':')[1]) end as event_traffic_country_attributed
	 -- extract the crm journey
	 , try(split(event_traffic_campaign_attributed,':')[5]) as event_traffic_crm_journey_attributed
	 -- group the crm journey - when null fill in with the raw crm journey
	 , coalesce(try(split( try(split(event_traffic_campaign_attributed,':')[5]), '_')[1]), try(split(event_traffic_campaign_attributed,':')[5])) as event_traffic_crm_journey_attributed_grouped
	 --
	 -- channel grouping attribution excl. sources
	 , case when (event_traffic_source_attributed_w_excl = '(direct)' and event_traffic_medium_attributed_w_excl = '(not set)') or event_traffic_medium_attributed_w_excl in ('(none)','direct','organic') then 'Direct & Organic'
            when event_traffic_medium_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail') or event_traffic_source_attributed_w_excl in ('email', 'e-mail', 'e_main', 'e mail') then 'Email'
            when event_traffic_medium_attributed_w_excl in ('push-notification','in-app-message') then 'Push & In-APP notification'
            when regexp_like(event_traffic_source_attributed_w_excl, '^(twitter|facebook|fb|instagram|ig|linkedin|pinterest|tiktok)$') and regexp_like(event_traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$') then 'global_social'
            when event_traffic_medium_attributed_w_excl = 'global_social' then 'Paid social'
            when event_traffic_medium_attributed_w_excl = 'global_display' then 'Retargeting'
            when event_traffic_medium_attributed_w_excl = 'pdp_share' or event_traffic_source_attributed_w_excl = 'invitation' then 'Viral' 
            when regexp_like(event_traffic_medium_attributed_w_excl, '^(affiliate|affiliatesl)$') then 'Affiliates'
            when event_traffic_medium_attributed_w_excl = 'referral' then 'Referral'
            when regexp_like(event_traffic_source_attributed_w_excl, '^(google|bing)$') and regexp_like(event_traffic_medium_attributed_w_excl, '^(.*cp.*|ppc|paid.*)$') then 'Paid search'
            else 'other'
	   end as channel_grouping_attributed_w_excl
	 --
	 -- extract the country for campaigns that have country index
	 , case when substring(event_traffic_campaign_attributed_w_excl, 3, 1) = ':' then upper(split(event_traffic_campaign_attributed_w_excl,':')[1]) end as event_traffic_country_attributed_w_excl
	 -- extract the crm journey
	 , try(split(event_traffic_campaign_attributed_w_excl,':')[5]) as event_traffic_crm_journey_attributed_w_excl
	 -- group by crm journey - when null fill in with the raw crm journey
	 , coalesce(try(split( try(split(event_traffic_campaign_attributed_w_excl,':')[5]), '_')[1]), try(split(event_traffic_campaign_attributed_w_excl,':')[5])) as event_traffic_crm_journey_attributed_w_excl_grouped
from base_w_attribution
)


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , *
	   --
	   -- calculate 7D metrics for the different attribution models
	   -- anticipated NMV
     , cast(
			sum(case when order_rows = 1 then amt_nmv_anticipated
     				 when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then amt_nmv_anticipated
     				 when touch_7d_rk_asc = 1 and attribution_window_7d = true then amt_nmv_anticipated
      	   		end) over w
			as double) as amt_nmv_anticipated_attributed_last_sum_7d
       --
     , cast(
			sum(case when order_rows = 1 then amt_nmv_anticipated
      				 when coalesce(touches_7d, 0) = 0 and order_row_rk = 1 then amt_nmv_anticipated
      				 when sessionvalue_v2_7d = 0 and attribution_window_7d = true then amt_nmv_anticipated / touches_7d
      				 when sessionvalue_v2_7d > 0 and attribution_window_7d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_7d as double) * amt_nmv_anticipated
       	   		end) over w
			as double) as amt_nmv_anticipated_attributed_sum_sessionvalue_v2_7d
     	--
     	-- Anticipated PC2
     , cast(
			sum(case when order_rows = 1 then amt_pc_2_anticipated
			    	 when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then amt_pc_2_anticipated
			    	 when touch_7d_rk_asc = 1 and attribution_window_7d = true then amt_pc_2_anticipated
      	   		end) over w
			as double) as amt_pc_2_anticipated_attributed_last_sum_7d
     	--
     , cast(
			sum(case when order_rows = 1 then amt_pc_2_anticipated
			    	when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then amt_pc_2_anticipated
			    	when sessionvalue_v2_7d = 0 and attribution_window_7d = true then amt_pc_2_anticipated / touches_7d
			    	when sessionvalue_v2_7d >0 and attribution_window_7d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_7d as double) * amt_pc_2_anticipated
      	   		end) over w
			as double) as amt_pc_2_anticipated_attributed_sessionvalue_v2_7d
     	--
     	-- Number of orders
     , cast(
			sum(case when order_rows = 1 then 1
					 when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then 1
					 when touch_7d_rk_asc = 1 and attribution_window_7d = true then 1
      			 end) over w
			as double) as order_quantity_attributed_last_sum_7d
     	--
     , cast(
			sum(case when order_rows = 1 then 1
		        	 when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then 1
		        	 when coalesce(touches_7d,0) = 0 and sessionvalue_v2_7d = 0 then cast(1 as double) / order_rows
		        	 when sessionvalue_v2_7d = 0 and attribution_window_7d = true then cast(1 as double) / touches_7d
		        	 when sessionvalue_v2_7d > 0 and attribution_window_7d = true then cast(session_value_v2 as double) / cast(sessionvalue_v2_7d as double) * 1
       	        end) over w
			as double) as order_quantity_attributed_sum_sessionvalue_v2_7d
     	--
     	-- Number of items
     , cast(
			sum(case when order_rows = 1 then qty_items_ordered
			    	 when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then qty_items_ordered
			    	 when touch_7d_rk_asc = 1 and attribution_window_7d = true then qty_items_ordered
      	   		end) over w
			as double) as order_items_attributed_last_7d
     	--
     , cast(
			sum(case when order_rows = 1 then qty_items_ordered
		        	 when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then qty_items_ordered
		        	 when sessionvalue_v2_7d = 0 and attribution_window_7d = true then qty_items_ordered / touches_7d
		        	 when sessionvalue_v2_7d > 0 and attribution_window_7d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_7d as double) * qty_items_ordered
      	        end) over w
			as double) as order_items_attributed_sessionvalue_v2_7d
    	--
     	--
     	--
     	-- calculate 14D metrics for the different attribution models
	    -- anticipated NMV
     , cast(
			sum(case when order_rows = 1 then amt_nmv_anticipated
     				 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then amt_nmv_anticipated
     				 when touch_14d_rk_asc = 1 and attribution_window_14d = true then amt_nmv_anticipated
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
     	--
     	-- Anticipated PC2
     , cast(
			sum(case when order_rows = 1 then amt_pc_2_anticipated
			   		 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then amt_pc_2_anticipated
			    	 when touch_14d_rk_asc = 1 and attribution_window_14d = true then amt_pc_2_anticipated
      	   		end) over w
			as double) as amt_pc_2_anticipated_attributed_last_sum_14d
     	--
     , cast(
			sum(case when order_rows = 1 then amt_pc_2_anticipated
			    	 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then amt_pc_2_anticipated
			    	 when sessionvalue_v2_14d = 0 and attribution_window_14d = true then amt_pc_2_anticipated / touches_14d
			    	 when sessionvalue_v2_14d > 0 and attribution_window_14d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_14d as double) * amt_pc_2_anticipated
      	   		end)  over w
			as double) as amt_pc_2_anticipated_attributed_sessionvalue_v2_14d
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
     	--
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
	   --
	   --
	   -- calculate 7D UTM dimensions
	 , case when coalesce(touches_7d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_7d = true then
              case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_source_attributed, event_traffic_source)
                   else event_traffic_source
              end
            else 'Outside attribution window'
       end as event_traffic_source_attr_7d
       --
     , case when coalesce(touches_7d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_7d = true then
              case when is_direct and days_since_previous_nondirect < 7 then coalesce(event_traffic_campaign_attributed, event_traffic_campaign)
                   else event_traffic_campaign
              end
            else 'Outside attribution window'
       end as event_traffic_campaign_attr_7d
       --
	 , case when coalesce(touches_7d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_7d = true then
              case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_medium_attributed, event_traffic_medium)
                   else event_traffic_medium
              end
            else 'Outside attribution window'
       end as event_traffic_medium_attr_7d
       --
	 , case when coalesce(touches_7d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_7d = true then
              case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(channel_grouping_attributed, channel_grouping)
                   else channel_grouping
              end
            else 'Outside attribution window'
       end as channel_grouping_attr_7d
       --
       --
       -- with exclusions
     , case when coalesce(touches_7d,0) = 0 then 'No tracking data'
            when attribution_window_7d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
              		case when regexp_like(coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign),'(?i)bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') then 'direct'
              		 	 else coalesce(event_traffic_campaign_attributed_w_excl, event_traffic_campaign)
              		end
              	   else event_traffic_campaign
              end
            else 'Outside attribution window'
       end as event_traffic_campaign_attr_excl_src_7d
       --
       --
     , case when coalesce(touches_7d,0) = 0 then 'No tracking data'
            when attribution_window_7d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
              		case when regexp_like(coalesce(event_traffic_source_attributed_w_excl, event_traffic_source),'(?i)bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') then 'direct'
              		 	 else coalesce(event_traffic_source_attributed_w_excl, event_traffic_source)
              		end
              	   else event_traffic_source
              end
            else 'Outside attribution window'
       end as event_traffic_source_attr_excl_src_7d
       --
       --
     , case when coalesce(touches_7d,0) = 0 then 'No tracking data'
            when attribution_window_7d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then
              		case when regexp_like(coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium),'(?i)bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') then 'direct'
              		 	 else coalesce(event_traffic_medium_attributed_w_excl, event_traffic_medium)
              		end
              	   else event_traffic_medium
              end
            else 'Outside attribution window'
       end as event_traffic_medium_attr_excl_src_7d
       --
       --
     , case when coalesce(touches_7d,0) = 0 then 'No tracking data'
            when attribution_window_7d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then coalesce(channel_grouping_attributed_w_excl, channel_grouping)
              	   else channel_grouping
              end
            else 'Outside attribution window'
       end as channel_grouping_attr_excl_src_7d
       --
       --
       --
       --
	   -- calculate 14D UTM dimensions
     , case when coalesce(touches_14d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_source_attributed, event_traffic_source)
                   else event_traffic_source
              end
            else 'Outside attribution window'
       end as event_traffic_source_attr_14d
       --
     , case when coalesce(touches_14d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_14d = true then
              case when is_direct and days_since_previous_nondirect < 7 then coalesce(event_traffic_campaign_attributed, event_traffic_campaign)
                   else event_traffic_campaign
              end
            else 'Outside attribution window'
       end as event_traffic_campaign_attr_14d
       --
	 , case when coalesce(touches_14d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(event_traffic_medium_attributed, event_traffic_medium)
                   else event_traffic_medium
              end
            else 'Outside attribution window'
       end as event_traffic_medium_attr_14d
       --
	 , case when coalesce(touches_14d,0) = 0 then 'No tracking data' -- if there is no touches -> then set no tracking data
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect < 7 then coalesce(channel_grouping_attributed, channel_grouping)
                   else channel_grouping
              end
            else 'Outside attribution window'
       end as channel_grouping_attr_14d
       --
       --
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
       --
       --
     , case when coalesce(touches_14d,0) = 0 then 'No tracking data'
            when attribution_window_14d = true then
              case when is_direct = true and days_since_previous_nondirect_or_excl < 7 then coalesce(channel_grouping_attributed_w_excl, channel_grouping)
              	   else channel_grouping
              end
            else 'Outside attribution window'
       end as channel_grouping_attr_excl_src_14d
from base_final
window w as (partition by order_code, order_row_rk)