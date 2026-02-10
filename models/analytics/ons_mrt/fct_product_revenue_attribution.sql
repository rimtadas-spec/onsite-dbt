{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["starburst","level6","many"],
    )
}}


-- set date variables
    -- start and end dates - final output
{% set start_date = var("start_dt_43") %}
{% set end_date = var("end_dt_1") %}

     -- for attribution processing
{% set start_date_attr = "date_add('day', " ~ -28 ~ ", date(" ~ start_date ~ ") )" %}


with dim_ga_sessions as (
select event_date
     , session_id
	 , max(user_id) as user_id
	 , max(application_language) as application_language
	 , max(first_traffic_source) as first_traffic_source
	 , max(first_traffic_medium) as first_traffic_medium
	 , max(first_traffic_campaign) as first_traffic_campaign
	 , max(first_traffic_content) as first_traffic_content
     , max(case when regexp_like(application_environment,'app_i') then 'app_ios' else application_environment end) as application_environment
     , max(device_category) as device_category
	 , max(case when user_club = 'status_group_basic' then 'basic'
	 			when user_club = 'status_group_10' then 'silver'
				when user_club = 'status_group_20' then 'gold'
				when user_club = 'status_group_30' then 'diamond'
				else null
	   	   end) as user_club
from {{ ref('dim_ga_sessions') }}
where event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )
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


-- get customer vip status 
, vip_status as (
select *
from {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} 
where report_date between date( {{ start_date }} ) and date( {{ end_date }} )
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
,
--Get all select/view item events last x days (x days order + 28 days attribution window)
attribution_events as (
select *
from {{ ref('dt_session_item_clicks_w_homefeed_attribution') }}
where user_id is not null
and event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )
) 


-- Get all orders (from backend), join on ga_transaction info  to flag if we have the data in GA
, base as (
select distinct
	   o.hyb_customer_id
	 , o.ga_customer_id 
	 , o.country_code_backend as customer_country_code
	 , cust.customer_gender
	 , cust.customer_registration_channel

     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.application_environment, o.application_environment_backend) as order_application_environment
     -- take tracking value if it exists and if not, take backend value
     , coalesce(dim.device_category, replace(o.device_backend,'phone','mobile')) as order_device_category

     -- take tracking value if it exists and if not, take backend value
	 , coalesce(case when club.status_group is null then 'na'
	 					when club.status_group!='nostatus' then club.status_group
						else 'na' end, 'na') as customer_club
	 , fc.cohort_timestamp_utc
	 , o.order_date 
	 , o.order_code 
	 , o.product_id
	 , o.product_color_code 
     , o.sap_style_id_with_cv_fallback
	 , o.product_variant_id
	 , o.order_timestamp_utc
     , o.qty_items_sold
	 , o.amt_nmv_before_return
     , o.amt_nmv_anticipated
     , o.amt_pc_2_operative_anticipated
     , o.amt_pc_2_reported_anticipated
	 , case when o.order_timestamp_utc <  date_add('day',-42, current_date) then o.qty_items_sold else qty_items_sold_prediction end as qty_items_sold_anticipated
     , o.amt_nmv_at_rrp
     , o.amt_discount_plus_voucher
	 , o.amt_nmv_after_discount
	 --
	 , o.session_id as ga_order_session_id
from  {{ ref('fct_order_item') }} o
left join dim_ga_sessions dim on o.order_date = dim.event_date and o.session_id = dim.session_id
left join dim_customer cust   on o.ga_customer_id = cust.ga_customer_id
left join vip_status  club on o.hyb_customer_id = club.webshop_customer_id and o.order_date = club.report_date
left join first_cohort fc	  on o.ga_customer_id = fc.ga_customer_id
--
where 
-- adapt the date period depending on whether the load is incremental or not
o.order_date between date( {{ start_date }} ) and date( {{ end_date }} )
and not o.is_cancelled
and not o.is_return_only
)


-- Check if the user had any sessions at all in GA4
, order_tracked as (
select distinct 
	   a.hyb_customer_id
	 , a.order_date
	 , a.order_code
	 , count(distinct b.session_id) as session_cnt
from base a
left join 
     dim_ga_sessions b
on a.ga_customer_id = b.user_id
and b.event_date between date_add('day', -28, a.order_date) and a.order_date
group by 1,2,3
)


-- Add the tracking info to the base table
, base_w_tracking as (
select a.*
     , b.session_cnt
from base a
left join order_tracked b on a.order_date = b.order_date and a.order_code = b.order_code

)



-- Join on the attributions to the order data, with key user id
-- The attribution event must happenbefore the order, 28 day window attribution
-- We join on the product id and not the item id, because we will attribute the list even if the product theoretically was found via colorselector
, base_w_attribution as (
select o.*
, a.event_name
, a.event_date
, a.session_id
, a.session_id_adj
, a.user_id
, a.event_timestamp_utc
, a.item_id
, a.product_id as touch_product_id
, a.product_color_code as touch_product_color_code
--, a.item_list_name
, a.item_list_id
, a.item_list_index
, a.item_list_gender
, a.item_list_is_luxury
, case when a.active_filter is null or REGEXP_LIKE(active_filter, '(?i)undefined|object') then 'no_filter' else a.active_filter end as active_filter
, a.active_filter_flag
, a.page_screen
, a.search_source
, a.item_list_name_1
, a.item_list_name_2
, a.item_list_name_3
, a.item_list_name_vf as item_list_name
, a.creative_name
, a.promotion_id
, a.first_click_timestamp as first_hf_click_timestamp
, a.is_feed_element as is_homefeed_element_click
, a.homefeed_element
, c.application_environment
, c.device_category
, c.application_language

-- traffic campaign, medium and source are only relevant for view item touches, so only filled if there is no item_list_name
, case when item_list_name is null or trim((item_list_name)) in ('','(not set)') then (c.first_traffic_campaign) end as first_traffic_campaign
, case when item_list_name is null or trim((item_list_name)) in ('','(not set)') then coalesce((c.first_traffic_medium), 'direct') end as first_traffic_medium
, case when item_list_name is null or trim((item_list_name)) in ('','(not set)') then coalesce((c.first_traffic_source), 'direct') end as first_traffic_source

	 , case when item_list_name is null or trim((item_list_name)) in ('','(not set)') then 'undefined'
			-- known PLPs
			when item_list_name_2 = 'campaigns' then 'stories list'
	 		when item_list_name_2 = 'designers' then 'designer list'
	 		when item_list_name_2 = 'search results' then 'search list'
			when item_list_name_2 = 'no search results' then 'no search result list'
            when item_list_name_2 like '%diamond%' then 'diamond article list'
            when item_list_name like '%diamond%' then 'diamond article slider'
	       	-- category PLPs
	       	when (coalesce(item_list_name_2, item_list_name_1)) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list'
	       	-- you might also like (with similar products)
			when regexp_like(item_list_name,'(?i)you might also like|similar') then 'you might also like'
			-- your recently viewed items
	       	when regexp_like(item_list_name,'(?i)your recently viewed items|last viewed products|lvp') then 'your recently viewed items'
	       	-- matching products
	       	when (item_list_name) = 'matching products' then (item_list_name)
	       	-- favourite desinger
	       	when regexp_like(item_list_name,'(?i)favourite designer|favourite designer new in') then 'favourite designer'
	       	-- standard desinger
	       	when regexp_like(item_list_name,'(?i)standard designer') then 'standard designer'
	       	-- wishlist
	       	when regexp_like(item_list_name,'(?i)wishlist') then 'wishlist'
	       	-- top seller & topseller
	       	when regexp_like(item_list_name,'(?i)top seller|topseller') then 'topseller'
			--product ad
			when item_list_name ='product ad' then 'product ad'
			--wl low stock - home pdp slider
			when item_list_name ='wl low stock' then 'wl low stock'
			--wl price drop -home pdp slider
			when item_list_name ='wl price drop' then 'wl price drop'
            --wl promotion - home pdp slider
            when item_list_name = 'wl promotion' then 'wl promotion'
            -- continue browsing - home pdp slider
            when item_list_name = 'continue browsing' then 'continue browsing'
			-- magazine
			when item_list_name like '%magazine%' then 'magazine'
	       	-- other - lists and also the view_item events
	       	else 'other'
	   end as item_list_grp
	 , date_diff('day',  cast(event_timestamp_utc as date), cast(order_timestamp_utc as date)) as days_before_transaction
	 -- count of select_item
  	 , sum(case when a.event_name = 'select_item' then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) as select_item_cnt
	 -- with select_item flag
	 , sum(case when a.event_name = 'select_item' then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) > 0 as with_select_item
	 --
	 -- count of touches
  	 , sum(case when a.event_name in ('select_item', 'view_item') then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) as touch_cnt
	 -- with attribution touch flag
	 , sum(case when a.event_name in ('select_item', 'view_item') then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) > 0 as with_attribution_touch
	 , row_number() over (partition by o.order_code, o.product_variant_id order by event_timestamp_utc desc) as touch_rk_desc
	 , row_number() over (partition by o.order_code, o.product_variant_id order by event_timestamp_utc asc) as touch_rk_asc
	 , CARDINALITY(SPLIT(case when a.active_filter is null or REGEXP_LIKE(active_filter, '(?i)undefined|object') then 'no_filter' else a.active_filter end , ', ')) as no_of_filters
from base_w_tracking o
left join 
     attribution_events a
on o.ga_customer_id = a.user_id
and a.event_timestamp_utc between date_add('day', -27, o.order_timestamp_utc) and o.order_timestamp_utc -- exclude all touchpoints outside the 0 to 27 days window, to the touchpoint timestamp
and o.product_id = a.product_id
left join
dim_ga_sessions c
on a.event_date = c.event_date and a.session_id = c.session_id
)



, filter_split as (
select a.*
, case when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%color%' then 'color'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%my%size%' then 'mysize'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%size%' then 'size'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%price%' then 'price'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%relativesaving%' then 'relativesaving'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%pattern%' then 'pattern'
    when LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) like '%collection%' then 'collection'
    when active_filter is null or REGEXP_LIKE(active_filter, '(?i)undefined|object|no_filter') then 'no_filter'
    else LOWER(trim(SPLIT_PART(filter_group_seperated, ':', 1))) end as filter_group
 from base_w_attribution a,
    UNNEST(SPLIT(a.active_filter, ',')) AS t(filter_group_seperated)
)

-- final output -- add final measure calcualtions & few more derived dimenions
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
	, *
-- create attribution level 1 grouping
	 , case when item_list_grp !='undefined' then item_list_grp
	 		when item_list_grp = 'undefined' then
				case when first_traffic_medium in ('pdp_share', 'direct') then first_traffic_medium
					 when first_traffic_medium in ('email', 'push-notification') then 'crm activities'
					 when first_traffic_medium not in ('pdp_share', 'direct', 'email', 'push-notification') then 'other traffic mediums'
					 else 'other'
				end
			else 'other'
	   end as attribution_level_1
	 -- create attribution grouping
	 , case when item_list_grp in ('category list','search list','designer list','stories list', 'wishlist', 'diamond article list') then item_list_grp
	 		when item_list_grp in ('you might also like', 'your recently viewed items', 'favourite designer',
									 'standard designer', 'topseller', 'wl low stock', 'wl price drop', 'product ad') then 'slider'
	 		else 'other'
	   end as attribution_grouped

	 -- list gender - only consider lists that start with a gender, otherwise set as 'undefined'
	 , coalesce(regexp_extract(item_list_name,'^women|^men|^kids'),'undefined') as gender
	 -- category - 1st level
	 , case when item_list_grp = 'category list' then item_list_name_2 end as category_level_1
	 -- category - 2nd level
	 , case when item_list_grp = 'category list' then item_list_name_3 end as category_level_2
	 -- category - 3rd level
	 , case when item_list_grp = 'category list' then split_part(item_list_name,'/',4)  end as category_level_3
	 -- category - number of levels - count the '/' in the item list name - the gender is not considered as a category
	 , case when item_list_grp = 'category list' and item_list_name like '%7/8 jeans%' then cast(regexp_count(item_list_name,'/') -1  as varchar) 
	 		when item_list_grp = 'category list' and item_list_name like '%kid%sweatshirts/hoodies%' then cast(regexp_count(item_list_name,'/') -1  as varchar) 
	 		when item_list_grp = 'category list' then  cast(regexp_count(item_list_name,'/') as varchar) end as category_levels
	 --
	 -- extract story/campaign id
	 , case when item_list_name_3 like '%supercategory%' then item_list_name_3
			when REGEXP_LIKE(item_list_name, '(?i)campaign|^/campaign_|^campaignday_') 
			then REGEXP_EXTRACT(item_list_name, '\d+')
			else null
        end as story_id
	 --
	 -- extract designer_id
	 , case when item_list_grp = 'designer list' then regexp_extract(item_list_name,'\d+') end as designer_id
	 --
	 -- has search results flag
	 , item_list_grp = 'search list' and item_list_name_2 = 'search results' as has_search_result
	 -- extract search term
	 , case when item_list_grp in ('search list', 'no search result list') then trim(replace(item_list_name_3,'+',' ')) end as search_term
	 -- count the number of words in the search term
	 , case when item_list_grp in ('search list', 'no search result list')
	 		then length(trim(replace(item_list_name_3,'+',' '))) - length(trim(replace(replace(item_list_name_3,'+',''),' ',''))) + 1 
	   end as search_term_word_count
	 --
	 -- nmv anticipated
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then amt_nmv_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (amt_nmv_anticipated/no_of_filters) end as amt_nmv_anticipated_attributed_first_touch
	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then amt_nmv_anticipated
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (amt_nmv_anticipated/no_of_filters) end as amt_nmv_anticipated_attributed_last_touch
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then amt_nmv_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (amt_nmv_anticipated/no_of_filters) end as amt_nmv_anticipated_attributed_first_touch_stories
	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then amt_nmv_anticipated   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_nmv_anticipated * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_nmv_anticipated  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_nmv_anticipated  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_nmv_anticipated * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (amt_nmv_anticipated/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (amt_nmv_anticipated/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (amt_nmv_anticipated/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (amt_nmv_anticipated/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (amt_nmv_anticipated/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  amt_nmv_anticipated_attributed_u_shape
	 --
	 -- nmv before return
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then amt_nmv_before_return
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (amt_nmv_before_return/no_of_filters) end as amt_nmv_before_return_attributed_first_touch
	, case when touch_rk_desc = 1 and filter_group ='no_filter' then amt_nmv_before_return
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (amt_nmv_before_return/no_of_filters) end as amt_nmv_before_return_attributed_last_touch
   	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then amt_nmv_before_return
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (amt_nmv_before_return/no_of_filters) end as amt_nmv_before_return_attributed_first_touch_stories
   	 , case when  filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then amt_nmv_before_return   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_nmv_before_return * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_nmv_before_return  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_nmv_before_return  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_nmv_before_return * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (amt_nmv_before_return/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (amt_nmv_before_return/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (amt_nmv_before_return/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (amt_nmv_before_return/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (amt_nmv_before_return/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  amt_nmv_before_return_attributed_u_shape
	 --
	 -- pc2 anticipated reported
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then amt_pc_2_reported_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (amt_pc_2_reported_anticipated/no_of_filters) end as amt_pc_2_reported_anticipated_attributed_first_touch

	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then amt_pc_2_reported_anticipated
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (amt_pc_2_reported_anticipated/no_of_filters) end as amt_pc_2_reported_anticipated_attributed_last_touch

	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then amt_pc_2_reported_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (amt_pc_2_reported_anticipated/no_of_filters) end as amt_pc_2_reported_anticipated_attributed_first_touch_stories

	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then amt_pc_2_reported_anticipated   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_pc_2_reported_anticipated * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_pc_2_reported_anticipated  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_pc_2_reported_anticipated  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_pc_2_reported_anticipated * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (amt_pc_2_reported_anticipated/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (amt_pc_2_reported_anticipated/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (amt_pc_2_reported_anticipated/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (amt_pc_2_reported_anticipated/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (amt_pc_2_reported_anticipated/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  amt_pc_2_reported_anticipated_attributed_u_shape

	   	 -- pc2 anticipated operative
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then amt_pc_2_operative_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (amt_pc_2_operative_anticipated/no_of_filters) end as amt_pc_2_operative_anticipated_attributed_first_touch

	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then amt_pc_2_operative_anticipated
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (amt_pc_2_operative_anticipated/no_of_filters) end as amt_pc_2_operative_anticipated_attributed_last_touch
		
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then amt_pc_2_operative_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (amt_pc_2_operative_anticipated/no_of_filters) end as amt_pc_2_operative_anticipated_attributed_first_touch_stories

	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then amt_pc_2_operative_anticipated   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_pc_2_operative_anticipated * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_pc_2_operative_anticipated  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_pc_2_operative_anticipated  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_pc_2_operative_anticipated * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (amt_pc_2_operative_anticipated/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (amt_pc_2_operative_anticipated/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (amt_pc_2_operative_anticipated/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (amt_pc_2_operative_anticipated/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (amt_pc_2_operative_anticipated/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  amt_pc_2_operative_anticipated_attributed_u_shape

	   	 -- quantity of items sold (before return)
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then qty_items_sold
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (qty_items_sold/no_of_filters) end as qty_items_sold_attributed_first_touch

	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then qty_items_sold
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (qty_items_sold/no_of_filters) end as qty_items_sold_attributed_last_touch

	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then qty_items_sold
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (qty_items_sold/no_of_filters) end as qty_items_sold_attributed_first_touch_stories

	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then qty_items_sold   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then qty_items_sold * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then qty_items_sold  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then qty_items_sold  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then qty_items_sold * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (qty_items_sold/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (qty_items_sold/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (qty_items_sold/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (qty_items_sold/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (qty_items_sold/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  qty_items_sold_attributed_u_shape


	   	 -- quantity of items sold anticipated
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then qty_items_sold_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (qty_items_sold_anticipated/no_of_filters) end as qty_items_sold_anticipated_attributed_first_touch

	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then qty_items_sold_anticipated
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (qty_items_sold_anticipated/no_of_filters) end as qty_items_sold_anticipated_attributed_last_touch

	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then qty_items_sold_anticipated
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (qty_items_sold_anticipated/no_of_filters) end as qty_items_sold_anticipated_attributed_first_touch_stories

	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then qty_items_sold_anticipated   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then qty_items_sold_anticipated * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then qty_items_sold_anticipated  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then qty_items_sold_anticipated  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then qty_items_sold_anticipated * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (qty_items_sold_anticipated/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (qty_items_sold_anticipated/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (qty_items_sold_anticipated/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (qty_items_sold_anticipated/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (qty_items_sold_anticipated/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  qty_items_sold_anticipated_attributed_u_shape

	   	 -- amt_discount_plus_voucher
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then amt_discount_plus_voucher
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (amt_discount_plus_voucher/no_of_filters) end as amt_discount_plus_voucher_attributed_first_touch

	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then amt_discount_plus_voucher
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (amt_discount_plus_voucher/no_of_filters) end as amt_discount_plus_voucher_attributed_last_touch

	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then amt_discount_plus_voucher
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (amt_discount_plus_voucher/no_of_filters) end as amt_discount_plus_voucher_attributed_first_touch_stories

	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then amt_discount_plus_voucher   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_discount_plus_voucher * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_discount_plus_voucher  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_discount_plus_voucher  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_discount_plus_voucher * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (amt_discount_plus_voucher/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (amt_discount_plus_voucher/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (amt_discount_plus_voucher/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (amt_discount_plus_voucher/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (amt_discount_plus_voucher/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  amt_discount_plus_voucher_attributed_u_shape

	   	 -- amt_nmv_at_rrp
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then amt_nmv_at_rrp
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (amt_nmv_at_rrp/no_of_filters) end as amt_nmv_at_rrp_attributed_first_touch

	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then amt_nmv_at_rrp
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (amt_nmv_at_rrp/no_of_filters) end as amt_nmv_at_rrp_attributed_last_touch

	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then amt_nmv_at_rrp
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (amt_nmv_at_rrp/no_of_filters) end as amt_nmv_at_rrp_attributed_first_touch_stories

	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then amt_nmv_at_rrp   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_nmv_at_rrp * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_nmv_at_rrp  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_nmv_at_rrp  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_nmv_at_rrp * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (amt_nmv_at_rrp/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (amt_nmv_at_rrp/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (amt_nmv_at_rrp/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (amt_nmv_at_rrp/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (amt_nmv_at_rrp/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  amt_nmv_at_rrp_attributed_u_shape



	   	 -- amt_nmv_after_discount
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' then amt_nmv_after_discount
	 	when touch_rk_asc = 1 and filter_group !='no_filter' then (amt_nmv_after_discount/no_of_filters) end as amt_nmv_after_discount_attributed_first_touch

	 , case when touch_rk_desc = 1 and filter_group ='no_filter' then amt_nmv_after_discount
	 	when touch_rk_desc = 1 and filter_group !='no_filter' then (amt_nmv_after_discount/no_of_filters) end as amt_nmv_after_discount_attributed_last_touch
	 , case when touch_rk_asc = 1 and filter_group ='no_filter' and item_list_grp = 'stories list' then amt_nmv_after_discount
	 	when touch_rk_asc = 1 and filter_group !='no_filter' and item_list_grp = 'stories list' then (amt_nmv_after_discount/no_of_filters) end as amt_nmv_after_discount_attributed_first_touch_stories

	 , case when filter_group ='no_filter' then 
	 (case when coalesce(touch_cnt,0) <= 1 then amt_nmv_after_discount   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then amt_nmv_after_discount * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then amt_nmv_after_discount  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then amt_nmv_after_discount  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then amt_nmv_after_discount * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end)
	   when filter_group !='no_filter' then
	   (case when coalesce(touch_cnt,0) <= 1 then (amt_nmv_after_discount/no_of_filters)   					-- if only one, then everything attributed to this
            when touch_cnt = 2 then (amt_nmv_after_discount/no_of_filters) * 0.5 							-- if 2 split 50/50
            when touch_cnt >= 3 and touch_rk_asc = 1 then (amt_nmv_after_discount/no_of_filters)  * 0.4   	-- if >=3 and the first touch -> 40%
            when touch_cnt >= 3 and touch_rk_desc = 1 then (amt_nmv_after_discount/no_of_filters)  * 0.4  	-- if >=3 and the last touch -> 40%
            when touch_cnt >= 3 then (amt_nmv_after_discount/no_of_filters) * 0.2 / (touch_cnt - 2)   		-- if >=3 and all between -> split the rest 20% equal
       end) end  amt_nmv_after_discount_attributed_u_shape

from filter_split
