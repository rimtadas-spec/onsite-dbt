{{
    config(
      materialized='incremental',
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","attribution","level1"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}


-- Step 1: Create base tables with data from Google analytics

-- Transactions from GA
with ga_trans as (
select distinct 
	   a.transaction_id
	 , max(b.session_id) as session_id
	 , max(cast(a.event_timestamp_utc as timestamp)) as transaction_timestamp
	 , max(lower(b.application_Environment)) as application_environment
	 , max(lower(b.device_category)) as device_category
from {{ ref('ga_transactions') }} a
left join 
     {{ ref('dim_ga_sessions') }} b 
on a.event_date = b.event_date 
and a.session_id = b.session_id
-- adapt the date period depending on whether the load is incremental or not
    {% if is_incremental() %}
        and b.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
    {% else %}
        and b.event_date between date('2024-02-12') and {{var("end_dt_1")}}
    {% endif %}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2024-02-12') and {{var("end_dt_1")}} -- only take data from 12.02.2024
{% endif %}
group by a.transaction_id
)


-- Attribution events from GA
, attributions as (
select user_id
	 , session_id
	 , event_date
	 , cast(event_timestamp as timestamp) as event_timestamp
	 , event_name
	 , lower(app_env_eventpar) as application_environment
	 , event_traffic_source
	 , regexp_replace(event_traffic_campaign,'%(25)*3A', ':') as event_traffic_campaign
     , event_traffic_medium
     , is_direct
     , days_since_previous_nondirect,hours_since_previous_nondirect
     , event_traffic_source_attributed
     , regexp_replace(event_traffic_campaign_attributed, '%(25)*3A', ':') as event_traffic_campaign_attributed
     , event_traffic_medium_attributed
     , days_since_previous_nondirect_or_excl
     , hours_since_previous_nondirect_or_excl
     , event_traffic_source_attributed_w_excl
     , regexp_replace(event_traffic_campaign_attributed_w_excl, '%(25)*3A', ':') as event_traffic_campaign_attributed_w_excl
     , event_traffic_medium_attributed_w_excl
     , cnt_addtocart 
     , cnt_addtowishlist
     , cnt_productclick
from {{ source('ga4_staging', 'ga4_attribution_events_final') }}
where user_id is not null
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	and event_date between {{var("start_dt_attr_14")}} and {{var("end_dt_1")}}
{% else %}
    and event_date between date('2024-01-29') and {{var("end_dt_1")}} -- only take data from 29.01.2024
{% endif %}
)



-- Step 2: Start building the dataset

-- Start with all orders, add the GA data from above. The key for joining is transaction id
, base as (
select distinct
       o.order_code
     , o.customer_id
     , cust.ga_customer_id
     , cust.customer_country_code
     , o.order_date
     , cast(o.order_timestamp as timestamp) as order_timestamp 
     , cast ( at_timezone ( with_timezone (o.order_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))  as order_timestamp_utc
     , o.amt_pc_2
     , o.amt_nmv
     , o.amt_nmv_before_return
     , o.qty_items_ordered
     --
     -- For the anticipated values, we use prediction up until 42 days after order date - thereafter we take the real value
     , case when o.order_timestamp < date_add('day', -{{var("anticipation_cut_over")}}, {{var("run_dt")}}) then o.amt_nmv else pr.amt_nmv_prediction end as amt_anticipated_nmv
     , case when o.order_timestamp < date_add('day', -{{var("anticipation_cut_over")}}, {{var("run_dt")}}) then o.amt_pc_2 else pr.amt_pc_2_prediction end as amt_pc_2_anticipated
     --
     , ga.transaction_timestamp as ga_order_timestamp
     , ga.session_id as ga_order_session_id
     , ga.application_environment as transaction_applicationenvironment
     , ga.device_category as transcation_device_category
from {{ source('dat_core', 'fct_order') }} o
left join 
     {{ source('dat_core', 'fct_order_return_prediction') }} pr
on o.order_code = pr.order_code
left join 
     ga_trans ga 
on o.order_code = ga.transaction_id
left join 
     {{ source('dat_core', 'dim_customer') }} cust 
on o.customer_id = cust.customer_id
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    o.order_date between date('2024-02-12') and {{var("end_dt_1")}} -- in case it's not increamental it will only take data from 02.12.2024
{% endif %}
and o.is_webshop
and not o.is_cancelled
and not o.is_return_only
)


-- Now join on the attributions, with key user id together with condition that the touch must happen before the order timestamp
-- We join 15 days back in time, but this is just to have a little buffer - later on the 7d and 14d windows will be created
-- Finally, we add some calculations for session value calculations, and days before transactions
, base_w_attribution as (
select *
     , coalesce(cnt_productclick,0) * 1 + coalesce(cnt_addtowishlist,0) * 10 + coalesce(cnt_addtocart,0) * 20 as session_value_v2
     , date_diff('day', cast(event_timestamp as date), cast(order_date as date)) as days_before_transaction
     , date_diff('day', cast(event_timestamp as date), cast(order_date as date))<=6  as attribution_window_7d
     , date_diff('day', cast(event_timestamp as date), cast(order_date as date))<=13  as attribution_window_14d
from (
	  select o.*
      	   , session_id
      	   , event_date
      	   , event_timestamp
      	   , event_name
      	   , application_environment
      	   , event_traffic_source
      	   , event_traffic_campaign
      	   , event_traffic_medium
      	   , is_direct
      	   , event_traffic_source_attributed
      	   , event_traffic_campaign_attributed
      	   , event_traffic_medium_attributed
      	   , days_since_previous_nondirect
      	   , event_traffic_source_attributed_w_excl
      	   , event_traffic_campaign_attributed_w_excl
      	   , event_traffic_medium_attributed_w_excl
      	   , days_since_previous_nondirect_or_excl
      	   , cnt_addtocart as cnt_addtocart
      	   , cnt_addtowishlist as cnt_addtowishlist
      	   , cnt_productclick as cnt_productclick
      	   , coalesce(cnt_addtocart,0) + coalesce(cnt_addtowishlist,0) as cnt_addto_events
      from base o
      left join attributions a on o.ga_customer_id = a.user_id and a.event_timestamp between date_add('day', -15, o.order_timestamp_utc) and o.order_timestamp_utc
	 )
)


-- Final base 1) add some additional dimension calculations; 2) format all columns to schema
, base_final as (
select order_code
	 , customer_id
	 , ga_customer_id
	 , customer_country_code
	 , order_date
	 , order_timestamp
	 , order_timestamp_utc
	 , amt_pc_2
	 , amt_nmv
	 , amt_nmv_before_return
	 , cast(qty_items_ordered as double) as qty_items_ordered
	 , amt_anticipated_nmv
	 , amt_pc_2_anticipated
	 , ga_order_timestamp
	 , ga_order_session_id
	 , transaction_applicationenvironment
	 , transcation_device_category
	 , session_id
	 , event_date
	 , event_timestamp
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
	 , cast(cnt_addtocart as double) as cnt_addtocart
	 , cast(cnt_addtowishlist as double) as cnt_addtowishlist
	 , cast(cnt_productclick as double) as cnt_productclick
	 , cast(cnt_addto_events as double) as cnt_addto_events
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
	 , case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp asc) end as touch_7d_rk_desc
	 , case when attribution_window_7d then row_number() over (partition by order_code, attribution_window_7d order by event_timestamp desc) end as touch_7d_rk_asc
	 --
	 -- Count the ascening/descending touch rank for 14d (needed to be able to identify last and first touch)
	 , case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp asc) end as touch_14d_rk_desc
	 , case when attribution_window_14d then row_number() over (partition by order_code, attribution_window_14d order by event_timestamp desc) end as touch_14d_rk_asc
	 --
	 -- Count the total number of A2* Events within the 7d and 14 d periods
	 , cast(sum(case when attribution_window_7d then cnt_addto_events end) over (partition by order_code) as double) as addto_events_7d
	 , cast(sum(case when attribution_window_14d then cnt_addto_events end) over (partition by order_code) as double) as addto_events_14d
	 --
	 -- sesssion value sum within 7d and 14d
	 , cast(sum(case when attribution_window_7d then session_value_v2 end) over (partition by order_code) as bigint) as sessionvalue_v2_7d
	 , cast(sum(case when attribution_window_14d then session_value_v2 end) over (partition by order_code) as bigint) as sessionvalue_v2_14d
	 --
	 -- count total nbr of rows per order code
	 , count(*) over (partition by order_code) as order_rows
	 , row_number() over (partition by order_code order by event_timestamp asc) as order_row_rk
	 --
	 -- count total nbr of rows with a ga user_id
	 , sum(case when session_id is not null then 1 end) over (partition by order_code) as order_rows_with_sessionid
	 -- with a ga visit flag
	 , coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 as with_ga_visit
	 --
	 -- tracked order in ga flag
	 , ga_order_timestamp is not null as ga_order_tracked
	 --
	 -- calculate order tracking status dimension
	 , case when ga_order_timestamp is not null and coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Traffic and order tracking'
	 		when ga_order_timestamp is not null and not coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Order tracking'
	 		when ga_order_timestamp is null and coalesce(sum(case when session_id is not null then 1 end) over (partition by order_code),0) > 0 then 'Traffic tracking'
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


select *
	   --
	   --
	   -- calculate 7D metrics for the different attribution models
	   -- anticipated NMV
     , cast(
			sum(case when order_rows = 1 then amt_anticipated_nmv
     				 when coalesce(touches_7d,0) = 0 and order_row_rk = 1 then amt_anticipated_nmv
     				 when touch_7d_rk_asc = 1 and attribution_window_7d = true then amt_anticipated_nmv
      	   		end) over w
			as double) as amt_nmv_anticipated_attributed_last_sum_7d
       --
     , cast(
			sum(case when order_rows = 1 then amt_anticipated_nmv
      				 when coalesce(touches_7d, 0) = 0 and order_row_rk = 1 then amt_anticipated_nmv
      				 when sessionvalue_v2_7d = 0 and attribution_window_7d = true then amt_anticipated_nmv / touches_7d
      				 when sessionvalue_v2_7d > 0 and attribution_window_7d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_7d as double) * amt_anticipated_nmv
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
			sum(case when order_rows = 1 then amt_anticipated_nmv
     				 when coalesce(touches_14d,0) = 0 and order_row_rk = 1 then amt_anticipated_nmv
     				 when touch_14d_rk_asc = 1 and attribution_window_14d = true then amt_anticipated_nmv
      	   		end) over w
			as double) as amt_nmv_anticipated_attributed_last_sum_14d
        --
     , cast(
			sum(case when order_rows = 1 then amt_anticipated_nmv
      				 when coalesce(touches_14d, 0) = 0 and order_row_rk = 1 then amt_anticipated_nmv
      				 when sessionvalue_v2_14d = 0 and attribution_window_14d = true then amt_anticipated_nmv / touches_14d
      				 when sessionvalue_v2_14d > 0 and attribution_window_14d = true then cast(session_value_v2 as double)/cast(sessionvalue_v2_14d as double) * amt_anticipated_nmv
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
