{{
    config(
      materialized='incremental',
      unique_key='order_date',
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","attribution"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}


-- Get all transactions last 42 days in GA
with ga_trans as (
select distinct
	   a.transaction_id
	 , max(a.user_pseudo_id) as user_pseudo_id
	 , max(b.session_id) as session_id
	 , max(cast(a.event_timestamp as timestamp)) as transaction_timestamp
	 , max(b.applicationenvironment) as applicationenvironment
from {{ source('ga4', 'ga4_transactions') }} a
left join 
     {{ source('ga4', 'ga4_sessions_dim') }} b
on a.event_date = b.event_date and a.user_pseudo_id = b.user_pseudo_id 
{% if is_incremental() %}
	and b.event_date >= {{var("start_dt_43")}}
{% endif %}
where a.event_date between date('2024-03-01') and {{var("end_dt_1")}} -- in case it's not increamental it will only take data from 01.03.2024
{% if is_incremental() %}
    and a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% endif %}
group by a.transaction_id
)


--Get all select/view item events last x days (x days order + 28 days attribution window)
, attribution_events as (
select user_id
	 , session_id
	 , event_date
	 , cast(event_timestamp as timestamp) as event_timestamp
	 , applicationEnvironment
	 , event_name
	 , item_id
	 , product_id
	 , product_color_code
	 , page_Screen_cleaned
	 , item_list_id
	 , item_list_name
	 , item_list_index
	 , is_luxury
	 , first_traffic_campaign
	 , first_traffic_medium
	 , first_traffic_source
	 , homefeed_campaign_firstevent_click
	 , homefeed_campaign_click
	 , homefeed_cql_firstevent_click
	 , homefeed_cql_click
from {{ source('ga4_staging', 'ga4_productattribution_events') }}
where 1 = 1 
and user_id is not null
{% if is_incremental() %}
	and event_date between {{var("start_dt_attr")}} and {{var("end_dt_1")}}
{% endif %}
)


-- Get all orders (from backend), join on ga_transaction info  to flag if we have the data in GA
, base as (
select distinct
	   o.customer_id
	 , cust.ga_customer_id 
	 , cust.customer_country_code
	 , o.order_date 
	 , o.order_code 
	 , o.product_variant_id
	 , o.product_id
	 , o.product_color_code 
	 , cast(o.order_timestamp as timestamp) as order_timestamp
	 , cast(order_timestamp AT TIME ZONE 'UTC' as timestamp) as order_timestamp_utc
	 , o.amt_pc_2
	 , o.amt_nmv
	 , o.amt_nmv_before_return
	 , o.qty_items_ordered
     --
	 -- For the anticipated values, we use prediction up until 40 days after order date - thereafter we take the real value
	 , case when o.order_timestamp <  date_add('day',-{{var("anticipation_cut_over")}}, current_date) then o.amt_nmv
     		else pr.amt_nmv_prediction
       end as amt_anticipated_nmv
     , case when o.order_timestamp <  date_add('day',-{{var("anticipation_cut_over")}}, current_date) then o.amt_pc_2
    	 	else pr.amt_pc_2_prediction
       end as amt_pc_2_anticipated
	 --
	 , ga.transaction_timestamp as ga_order_timestamp
	 , ga.session_id as ga_order_session_id
	 , ga.applicationenvironment as transaction_applicationenvironment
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
where o.order_date between date('2024-03-01') and {{var("end_dt_1")}} -- in case it's not increamental it will only take data from 01.03.2024
{% if is_incremental() %}
	and o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% endif %}
and o.is_webshop
and not o.is_cancelled
and not o.is_return_only
)


-- Check if the user had any sessions at all in GA4
, order_tracked as (
select distinct 
	   a.customer_id
	 , a.order_date
	 , a.order_code
	 , count(distinct b.session_id) as session_cnt
from base a
left join 
     {{ source('ga4', 'ga4_sessions_dim') }} b
on a.ga_customer_id = b.user_id
and b.event_date between date_add('day', -28, a.order_date) and a.order_date
{% if is_incremental() %}
	-- this line just to not query the entire sessions_dim table, we actually only need 35 days back maximum (28 days plus 7 days order dates)
	and b.event_date >= {{var("start_dt_43")}}
{% endif %}
group by 1,2,3
)


-- Add the tracking info to the base table
, base1 as (
select a.*
     , b.session_cnt
from base a
left join order_tracked b on a.order_date = b.order_date and a.order_code = b.order_code
)


-- Filter the select item events (only keep the ones where the user had a purchase)
, attribution_events_filtered as (
select *
from attribution_events
where 1 = 1
and user_id in (select distinct ga_customer_id from base1)
)


-- Join on the attributions to the order data, with key user id
-- The attribution event must happenbefore the order, 28 day window attribution
-- We join on the product id and not the item id, because we will attribute the list even if the product theoretically was found via colorselector
, base2 as (
select o.*
	 , user_id
	 , session_id
	 , event_date
	 , cast(event_timestamp as timestamp) as event_timestamp
	 , event_name
	 , applicationEnvironment
	 , item_id
	 , page_Screen_cleaned
	 , item_list_id
	 , item_list_name
	 , item_list_index
	 , s.is_luxury as item_list_is_luxury
	 , s.product_id as touch_product_id
	 , s.product_color_code as touch_product_color_code
	 , s.first_traffic_campaign
	 , s.first_traffic_medium
	 , s.first_traffic_source
	 , s.homefeed_campaign_firstevent_click
	 , s.homefeed_cql_firstevent_click
	 , case when s.homefeed_campaign_click = true then true else false end as homefeed_campaign_click
	 , case when s.homefeed_cql_click = true then true else false end as homefeed_cql_click
from base1 o
left join 
     attribution_events_filtered s
on o.ga_customer_id = s.user_id
and s.event_timestamp between date_add('day', -28, o.order_timestamp_utc) and o.order_timestamp_utc
and o.product_id = s.product_id
)


-- final table and column formats
select customer_id
	 , ga_customer_id
	 , customer_country_code
	 , order_date
	 , order_code
	 , product_variant_id
	 , product_id
	 , product_color_code
	 , cast(order_timestamp as timestamp(6)) as order_timestamp
	 , cast(order_timestamp_utc  as timestamp(6)) as order_timestamp_utc
	 , amt_pc_2
	 , amt_nmv
	 , amt_nmv_before_return
	 , qty_items_ordered
	 , amt_anticipated_nmv
	 , amt_pc_2_anticipated
	 , cast(ga_order_timestamp as timestamp(6)) as ga_order_timestamp
	 , ga_order_session_id
	 , transaction_applicationenvironment
	 , session_cnt
	 , session_id
	 , event_date
	 , cast(event_timestamp as timestamp(6)) as event_timestamp
	 , event_name
	 , applicationenvironment
	 , item_id
	 , page_screen_cleaned
	 , item_list_id
	 , item_list_name
	 , item_list_index
	 , item_list_is_luxury
	 , touch_product_id
	 , touch_product_color_code
	 , first_traffic_campaign
	 , first_traffic_medium
	 , first_traffic_source
	 , cast(homefeed_campaign_firstevent_click as timestamp(6)) as homefeed_campaign_firstevent_click
	 , cast(homefeed_cql_firstevent_click as timestamp(6)) as homefeed_cql_firstevent_click
	 , homefeed_campaign_click
	 , homefeed_cql_click
	 , date_diff('day',  cast(event_timestamp as date), cast(order_date as date)) as days_before_transaction
  	 , sum(case when event_name = 'select_item' then 1 else 0 end) over (partition by order_code, product_variant_id) as select_item_cnt
  	 , sum(case when event_name in ('select_item', 'view_item') then 1 else 0 end) over (partition by order_code, product_variant_id) as touch_cnt
	 , row_number() over (partition by order_code, product_variant_id order by event_timestamp desc) as touch_rk_desc
	 , row_number() over (partition by order_code, product_variant_id order by event_timestamp asc) as touch_rk_asc
from base2