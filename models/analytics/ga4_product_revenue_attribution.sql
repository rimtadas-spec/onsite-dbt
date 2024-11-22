{{
    config(
      materialized='incremental',
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","attribution", "level1"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}


-- Get all transactions last 42 days in GA
with ga_trans as (
select distinct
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
{% if is_incremental() %}
	and b.event_date >= {{var("start_dt_43")}}
{% else %}
    and a.event_date >= date('2024-03-01')
{% endif %}
--
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2024-03-01') and {{var("end_dt_1")}}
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
	 , device_category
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
where user_id is not null
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    and event_date between {{var("start_dt_attr")}} and {{var("end_dt_1")}}
{% else %}
    and event_date between date('2024-02-02') and {{var("end_dt_1")}}
{% endif %}
)


-- Get all orders (from backend), join on ga_transaction info  to flag if we have the data in GA
, base as (
select distinct
	   o.customer_id
	 , cust.ga_customer_id 
	 , cust.customer_country_code
	 , case when lower(cust.customer_vip_level) like 'basic' then '0_Basic'
			when lower(cust.customer_vip_level) like 'silver' then '1_Silver'
			when lower(cust.customer_vip_level) like 'gold' then '2_Gold'
			when lower(cust.customer_vip_level) like 'diamond' then '3_Diamond'
			else 'undefined' end as user_club
	 , o.order_date 
	 , o.order_code 
	 , o.product_variant_id
	 , o.product_id
	 , o.product_color_code 
	 , cast(o.order_timestamp as timestamp) as order_timestamp
	 , cast ( at_timezone ( with_timezone (o.order_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))  as order_timestamp_utc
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
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	o.order_date between date('2024-03-01') and {{var("end_dt_1")}} 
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
     {{ ref('dim_ga_sessions') }} b
on a.ga_customer_id = b.user_id
and b.event_date between date_add('day', -28, a.order_date) and a.order_date
{% if is_incremental() %}
	-- this line just to not query the entire sessions_dim table, we actually only need 35 days back maximum (28 days plus 7 days order dates)
	and b.event_date >= {{var("start_dt_43")}}
{% endif %}
group by 1,2,3
)


-- Add the tracking info to the base table
, base_w_tracking as (
select a.*
     , b.session_cnt
from base a
left join order_tracked b on a.order_date = b.order_date and a.order_code = b.order_code
)


-- Filter the select item events (only keep the ones where the user had a purchase)
, attribution_events_filtered as (
select *
from attribution_events
where user_id in (select distinct ga_customer_id from base_w_tracking)
)


-- Join on the attributions to the order data, with key user id
-- The attribution event must happenbefore the order, 28 day window attribution
-- We join on the product id and not the item id, because we will attribute the list even if the product theoretically was found via colorselector
, base_w_attribution as (
select o.*
	 , user_id
	 , session_id
	 , event_date
	 , cast(event_timestamp as timestamp) as event_timestamp
	 , event_name
	 , applicationEnvironment
	 , device_category
	 , item_id
	 , page_Screen_cleaned
	 , item_list_id
	 , lower(item_list_name) as item_list_name
	 , item_list_index
	 , lower(s.is_luxury) as item_list_is_luxury
	 , s.product_id as touch_product_id
	 , s.product_color_code as touch_product_color_code
	 -- traffic campaign, medium and source are only relevant for view item touches, so only filled if there is no item_list_name
	 , case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then lower(s.first_traffic_campaign) end as first_traffic_campaign
	 , case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then coalesce(lower(s.first_traffic_medium), 'direct') end as first_traffic_medium
	 , case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then coalesce(lower(s.first_traffic_source), 'direct') end as first_traffic_source
	 , s.homefeed_campaign_firstevent_click
	 , s.homefeed_cql_firstevent_click
	 , case when s.homefeed_campaign_click = true then true else false end as homefeed_campaign_click
	 , case when s.homefeed_cql_click = true then true else false end as homefeed_cql_click
	 , case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then 'undefined'
			-- known PLPs
			when lower(split_part(item_list_name,'/',2)) = 'campaigns' then 'stories list'
	 		when lower(split_part(item_list_name,'/',2)) = 'designers' then 'designer list'
	 		when lower(split_part(item_list_name,'/',2)) in ('search results','no search results') then 'search list'
	       	-- category PLPs
	       	when lower(coalesce(split_part(item_list_name,'/',2), split_part(item_list_name,'/',1))) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list'
	       	-- you might also like (with similar products)
			when regexp_like(item_list_name,'(?i)you might also like|similar') then 'you might also like'
			-- your recently viewed items
	       	when regexp_like(item_list_name,'(?i)your recently viewed items|last viewed products|lvp') then 'your recently viewed items'
	       	-- matching products
	       	when lower(item_list_name) = 'matching products' then lower(item_list_name)
	       	-- favourite desinger
	       	when regexp_like(item_list_name,'(?i)favourite designer') then 'favourite designer'
	       	-- standard desinger
	       	when regexp_like(item_list_name,'(?i)standard designer') then 'standard designer'
	       	-- wishlist
	       	when regexp_like(item_list_name,'(?i)wishlist') then 'wishlist'
	       	-- top seller & topseller
	       	when regexp_like(item_list_name,'(?i)top seller|topseller') then 'topseller'
	       	-- other - lists such as 'magazine' or 'product ad'
	       	else 'other'
	   end as item_list_grp
from base_w_tracking o
left join 
     attribution_events_filtered s
on o.ga_customer_id = s.user_id
and s.event_timestamp between date_add('day', -28, o.order_timestamp_utc) and o.order_timestamp_utc
and o.product_id = s.product_id
)


-- final base table - calculate dimensions necessary for the final metrics' calculations
, base_final as (
select customer_id
	 , ga_customer_id
	 , customer_country_code
	 , user_club
	 , order_date
	 , order_code
	 , product_variant_id
	 , product_id
	 , product_color_code
	 , cast(order_timestamp as timestamp(3)) as order_timestamp
	 , cast(order_timestamp_utc  as timestamp(3)) as order_timestamp_utc
	 , amt_pc_2
	 , amt_nmv
	 , amt_nmv_before_return
	 , qty_items_ordered
	 , amt_anticipated_nmv
	 , amt_pc_2_anticipated
	 , cast(ga_order_timestamp as timestamp(3)) as ga_order_timestamp
	 , ga_order_session_id
	 , transaction_applicationenvironment
	 , transaction_device_category
	 --
	 -- count of sessions
	 , session_cnt
	 -- with ga session flag
	 , session_cnt > 0 as with_ga_session
	 --
	 , session_id
	 , event_date
	 , cast(event_timestamp as timestamp(3)) as event_timestamp
	 , event_name
	 , applicationenvironment
	 , device_category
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
	 --
	 -- count of select_item
  	 , sum(case when event_name = 'select_item' then 1 else 0 end) over (partition by order_code, product_variant_id) as select_item_cnt
	 -- with select_item flag
	 , sum(case when event_name = 'select_item' then 1 else 0 end) over (partition by order_code, product_variant_id) > 0 as with_select_item
	 --
	 -- count of touches
  	 , sum(case when event_name in ('select_item', 'view_item') then 1 else 0 end) over (partition by order_code, product_variant_id) as touch_cnt
	 -- with attribution touch flag
	 , sum(case when event_name in ('select_item', 'view_item') then 1 else 0 end) over (partition by order_code, product_variant_id) > 0 as with_attribution_touch
	 --
	 , row_number() over (partition by order_code, product_variant_id order by event_timestamp desc) as touch_rk_desc
	 , row_number() over (partition by order_code, product_variant_id order by event_timestamp asc) as touch_rk_asc
	 -- 
	 , item_list_grp
	 -- list gender - only consider lists that start with a gender, otherwise set as 'undefined'
	 , coalesce(regexp_extract(item_list_name,'^women|^men|^kids'),'undefined') as gender
	 -- category - 1st level
	 , case when item_list_grp = 'category list' then split_part(item_list_name,'/',2) end as category_level_1
	 -- category - 2nd level
	 , case when item_list_grp = 'category list' then split_part(item_list_name,'/',3) end as category_level_2
	 -- category - 3rd level
	 , case when item_list_grp = 'category list' then split_part(item_list_name,'/',4) end as category_level_3
	 -- category - number of levels - count the '/' in the item list name - the gender is not considered as a category
	 , case when item_list_grp = 'category list' then cast(regexp_count(item_list_name,'/') as varchar) end as category_levels
	 --
	 -- extract story/campaign id
	 , CASE 
			WHEN REGEXP_LIKE(item_list_name, '(?i)campaign|^/campaign_|^campaignday_') 
			THEN REGEXP_EXTRACT(item_list_name, '\d+')
			ELSE NULL
        END as story_id
	 --
	 -- extract designer_id
	 , case when item_list_grp = 'designer list' then regexp_extract(item_list_name,'\d+') end as designer_id
	 --
	 -- has search results flag
	 , item_list_grp = 'search list' and split_part(item_list_name,'/',2) = 'search results' as has_search_result
	 -- extract search term
	 , case when item_list_grp = 'search list' then trim(replace(split_part(item_list_name,'/',3),'+',' ')) end as search_term
	 -- count the number of words in the search term
	 , case when item_list_grp = 'search list'
	 		then length(trim(replace(split_part(item_list_name,'/',3),'+',' '))) - length(trim(replace(replace(split_part(item_list_name,'/',3),'+',''),' ',''))) + 1 
	   end as search_term_word_count
	 --
	 -- create attribution level 1 grouping
	 , case when item_list_grp in ('category list','search list','designer list','stories list','wishlist','you might also like','your recently viewed items') then item_list_grp
	 		when item_list_grp = 'undefined' then
				case when first_traffic_medium in ('pdp_share', 'direct') then first_traffic_medium
					 when first_traffic_medium in ('email', 'push-notification') then 'crm activities'
					 when first_traffic_medium not in ('pdp_share', 'direct', 'email', 'push-notification') then 'other traffic mediums'
					 else 'other'
				end
			else 'other'
	   end as attribution_level_1
	 -- create attribution level 2 grouping
	 , case when item_list_grp in ('category list','search list','designer list','stories list') then item_list_name
	 		when item_list_grp = 'undefined' then first_traffic_medium
			else item_list_grp
	   end as attribution_level_2
	 -- create attribution grouping
	 , case when item_list_grp in ('category list','search list','designer list','stories list') then item_list_grp
	 		else 'other'
	   end as attribution_grouped
from base_w_attribution
)


-- final output -- add final measure calcualtions
select *
	 --
	 -- nmv anticipated
	 , case when touch_rk_asc = 1 then amt_anticipated_nmv end as amt_anticipated_nmv_attributed_first_touch
	 , case when touch_rk_desc = 1 then amt_anticipated_nmv end as amt_anticipated_nmv_attributed_last_touch
	 , case when touch_rk_asc = 1 and item_list_grp = 'stories list' then amt_anticipated_nmv end as amt_anticipated_nmv_attributed_first_touch_stories
	 , case when coalesce(touch_cnt,0) <= 1 then amt_anticipated_nmv   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_anticipated_nmv * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_anticipated_nmv  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_anticipated_nmv  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_anticipated_nmv * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end amt_anticipated_nmv_attributed_u_shape
	 --
	 -- nmv before return
	 , case when touch_rk_asc = 1 then amt_nmv_before_return end as amt_nmv_before_return_attributed_first_touch
   	 , case when touch_rk_desc = 1 then amt_nmv_before_return end as amt_nmv_before_return_attributed_last_touch
   	 , case when touch_rk_asc = 1 and item_list_grp = 'stories list' then amt_nmv_before_return end as amt_nmv_before_return_attributed_first_touch_stories
   	 , case when coalesce(touch_cnt,0) <= 1 then amt_nmv_before_return            		-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_nmv_before_return * 0.5               			-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_nmv_before_return  * 0.4	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_nmv_before_return  * 0.4 -- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_nmv_before_return * 0.2 / (touch_cnt - 2)      -- if >=3 and all between -> split the rest 20% equal
       end amt_nmv_before_return_attributed_u_shape
	 --
	 -- pc2 anticipated
	 , case when touch_rk_asc = 1 then amt_pc_2_anticipated end as amt_pc_2_anticipated_attributed_first_touch
     , case when touch_rk_desc = 1 then amt_pc_2_anticipated end as amt_pc_2_anticipated_attributed_last_touch
     , case when touch_rk_asc = 1 and item_list_grp = 'stories list' then amt_pc_2_anticipated end as amt_pc_2_anticipated_attributed_first_touch_stories
     , case when coalesce(touch_cnt,0) <= 1 then amt_pc_2_anticipated            		-- if only one, then everything attributed to this
          	when touch_cnt = 2 then amt_pc_2_anticipated * 0.5               			-- if 2 split 50/50
          	when touch_cnt >= 3 and touch_rk_asc = 1 then amt_pc_2_anticipated  * 0.4   -- if >=3 and the first touch -> 40%
          	when touch_cnt >= 3 and touch_rk_desc = 1 then amt_pc_2_anticipated  * 0.4	-- if >=3 and the last touch -> 40%
          	when touch_cnt >= 3 then amt_pc_2_anticipated * 0.2 / (touch_cnt - 2)      	-- if >=3 and all between -> split the rest 20% equal
     end amt_pc_2_anticipated_attributed_u_shape
from base_final
