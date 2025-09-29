{{
    config(
	  materialized='incremental',
      unique_key='order_date',
	  incremental_strategy='delete+insert',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["starburst","level3","many"],
	  on_schema_change='append_new_columns',
    )
}}


-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates - final output
{% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



     -- for attribution processing
{% set start_date_attr = "date_add('day', " ~ -28 ~ ", date(" ~ start_date ~ ") )" %}



-- Get all transactions last 42 days in GA
with ga_trans as (
select 
	   a.transaction_id
	 , max(b.session_id) as session_id
	 , max(cast(a.event_timestamp_utc as timestamp)) as transaction_timestamp
	 , max(b.application_environment) as applicationenvironment
	 , max(lower(b.device_category)) as device_category
from {{ ref('ga_transactions') }} a
left join 
     {{ ref('dim_ga_sessions') }} b
on a.event_date = b.event_date and a.session_id = b.session_id
-- if incremental, don't run the full ga4_sessions_dim table
	and b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )

--
where

    a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )

group by a.transaction_id
)
, vip_status as (
	select a.*, customer_id
	from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
	left join
	 {{ source('dat_core', 'dim_customer') }} b
	on a.webshop_customer_id = b.hyb_customer_id
	and report_date between date( {{ start_date }} ) and date( {{ end_date }} )
)

-- Get all orders (from backend), join on ga_transaction info  to flag if we have the data in GA
, base as (
select distinct
	   o.customer_id
	 , cust.ga_customer_id 
	 , cust.customer_country_code
	 , case when lower(vip.status_group) is null then 'na'
			when lower(vip.status_group) !='nostatus' then vip.status_group
			else 'na' end as user_club
	 , o.order_date 
	 , o.order_code 
	 , o.product_variant_id
	 , o.product_id
	 , o.product_color_code 
	 , cast(o.order_timestamp as timestamp) as order_timestamp
	 , cast ( at_timezone ( with_timezone (o.order_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))  as order_timestamp_utc
	 , o.amt_pc_2_reported as amt_pc_2
	 , o.amt_nmv
	 , o.amt_nmv_before_return
	 , o.qty_items_ordered
     --
	 -- For the anticipated values, we use prediction up until 40 days after order date - thereafter we take the real value
	 , case when o.order_timestamp <  date_add('day',-{{var("anticipation_cut_over")}}, current_date) then o.amt_nmv
     		else pr.amt_nmv_prediction
       end as amt_anticipated_nmv
     , case when o.order_timestamp <  date_add('day',-{{var("anticipation_cut_over")}}, current_date) then o.amt_pc_2_reported
    	 	else pr.amt_pc_2_reported_prediction
       end as amt_pc_2_anticipated
	 --
	 , ga.transaction_timestamp as ga_order_timestamp
	 , ga.session_id as ga_order_session_id
	 , ga.applicationenvironment as transaction_applicationenvironment
	 , ga.device_category as transaction_device_category
from {{ source('dat_core', 'fct_order_item') }} o
left join 
     {{ source('dat_core', 'fct_order_item_return_prediction_product_variant') }} pr
on o.order_code = pr.order_code and o.product_variant_id =pr.product_variant_id
left join 
     ga_trans ga 
on o.order_code = ga.transaction_id
left join 
     {{ source('dat_core', 'dim_customer') }} cust
on o.customer_id = cust.customer_id

left join vip_status vip 

on o.customer_id = vip.customer_id 
and o.order_date = vip.report_date
--
where 

	o.order_date between date( {{ start_date }} ) and date( {{ end_date }} )

and o.is_webshop
and not o.is_cancelled
and not o.is_return_only
)


-- Check if the user had any sessions at all in GA4
, order_tracked as (
select  
	   a.customer_id
	 , a.order_date
	 , a.order_code
	 , count(distinct b.session_id) as session_cnt
from base a
left join 
     {{ ref('dim_ga_sessions') }} b
on a.ga_customer_id = b.user_id
and b.event_date between date_add('day', -28, a.order_date) and a.order_date
	-- this line just to not query the entire sessions_dim table, we actually only need 35 days back maximum (28 days plus 7 days order dates)
	and b.event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )

group by 1,2,3
)


-- Add the tracking info to the base table
, base_w_tracking as (
select a.*
     , b.session_cnt
from base a
left join order_tracked b on a.order_date = b.order_date and a.order_code = b.order_code
)
select * from base_w_tracking