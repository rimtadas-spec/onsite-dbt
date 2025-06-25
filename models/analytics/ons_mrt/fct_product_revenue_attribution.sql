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
{% set start_date = "date_add('day', " ~ -2 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


{% set start_date = "'2025-06-03'" %}
{% set end_date = "'2025-06-03'" %}
{% set start_date_43 = "date_add('day', " ~ -43 ~ ", date(" ~ end_date ~ ") )" %}


     -- for attribution processing
{% set start_date_attr = "date_add('day', " ~ -28 ~ ", date(" ~ start_date ~ ") )" %}
{% set start_date_attr_43 = "date_add('day', " ~ -43 ~ ", date(" ~ start_date_43 ~ ") )" %}

--create table iceberg.ons_analytics_mrt.fct_product_revenue_attribution
--WITH (partitioning = ARRAY['order_date']) AS
with 

--Get all select/view item events last x days (x days order + 28 days attribution window)
attribution_events as (
select *
from {{ ref('dt_session_item_clicks_w_homefeed_attribution') }}
where user_id is not null
and (event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )
or event_date between date( {{ start_date_attr_43 }} ) and date( {{ start_date_43 }} )
)
) 


-- Get all orders (from backend), join on ga_transaction info  to flag if we have the data in GA
, base as (
select distinct
	   o.hyb_customer_id
	 , o.ga_customer_id 
	 , o.country_code_backend
	 , o.application_environment_backend as order_application_environment
     , replace(o.device_backend,'phone','mobile') as order_device_category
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
	 --
	 , o.session_id as ga_order_session_id
from  {{ ref('fct_order_item') }} o

--
where 
-- adapt the date period depending on whether the load is incremental or not
(o.order_date between date( {{ start_date }} ) and date( {{ end_date }} )
or o.order_date = date( {{ start_date_43 }} ))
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
     {{ ref('dim_ga_sessions') }} b
on a.ga_customer_id = b.user_id
and b.event_date between date_add('day', -28, a.order_date) and a.order_date
and (event_date between date( {{ start_date_attr }} ) and date( {{ end_date }} )
or event_date between date( {{ start_date_attr_43 }} ) and date( {{ start_date_43 }} ))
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
, a.event_name
--, a.item_list_name
, a.item_list_id
, a.item_list_index
, a.item_list_gender
, a.item_list_is_luxury
, a.active_filter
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


	 -- traffic campaign, medium and source are only relevant for view item touches, so only filled if there is no item_list_name
	 --, case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then lower(s.first_traffic_campaign) end as first_traffic_campaign
	 --, case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then coalesce(lower(s.first_traffic_medium), 'direct') end as first_traffic_medium
	 --, case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then coalesce(lower(s.first_traffic_source), 'direct') end as first_traffic_source

	 , case when item_list_name is null or trim(lower(item_list_name)) in ('','(not set)') then 'undefined'
			-- known PLPs
			when item_list_name_2 = 'campaigns' then 'stories list'
	 		when item_list_name_2 = 'designers' then 'designer list'
	 		when item_list_name_2 = 'search results' then 'search list'
			when item_list_name_2 = 'no search results' then 'no search result list'
	       	-- category PLPs
	       	when (coalesce(item_list_name_2, item_list_name_1)) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list'
	       	-- you might also like (with similar products)
			when regexp_like(item_list_name,'(?i)you might also like|similar') then 'you might also like'
			-- your recently viewed items
	       	when regexp_like(item_list_name,'(?i)your recently viewed items|last viewed products|lvp') then 'your recently viewed items'
	       	-- matching products
	       	when (item_list_name) = 'matching products' then (item_list_name)
	       	-- favourite desinger
	       	when regexp_like(item_list_name,'(?i)favourite designer') then 'favourite designer'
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
			-- magazine
			when item_list_name like '%magazine%' then 'magazine'
	       	-- other - lists and also the view_item events
	       	else 'other'
	   end as item_list_grp
	 -- count of select_item
  	 , sum(case when event_name = 'select_item' then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) as select_item_cnt
	 -- with select_item flag
	 , sum(case when event_name = 'select_item' then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) > 0 as with_select_item
	 --
	 -- count of touches
  	 , sum(case when event_name in ('select_item', 'view_item') then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) as touch_cnt
	 -- with attribution touch flag
	 , sum(case when event_name in ('select_item', 'view_item') then 1 else 0 end) over (partition by  o.order_code, o.product_variant_id) > 0 as with_attribution_touch
	 , row_number() over (partition by o.order_code, o.product_variant_id order by event_timestamp_utc desc) as touch_rk_desc
	 , row_number() over (partition by o.order_code, o.product_variant_id order by event_timestamp_utc asc) as touch_rk_asc
	 , case when active_filter_flag then CARDINALITY(SPLIT(active_filter, ', ')) else null end as no_of_filters
from base_w_tracking o
left join 
     attribution_events a
on o.ga_customer_id = a.user_id
and a.event_timestamp_utc between date_add('day', -28, o.order_timestamp_utc) and o.order_timestamp_utc
and o.product_id = a.product_id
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
    UNNEST(SPLIT(coalesce(a.active_filter,'no_filter'), ',')) AS t(filter_group_seperated)

)

--select * from filter_split
--where order_code ='2137670261'
--and ordeR_date =date'2025-06-03'
--order by order_code, product_id, product_color_code , sap_style_id_with_cv_fallback

-- final output -- add final measure calcualtions & few more derived dimenions
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
	, *
	 -- list gender - only consider lists that start with a gender, otherwise set as 'undefined'
	 , coalesce(regexp_extract(item_list_name,'^women|^men|^kids'),'undefined') as gender
	 -- category - 1st level
	 , case when item_list_grp = 'category list' then item_list_name_2 end as category_level_1
	 -- category - 2nd level
	 , case when item_list_grp = 'category list' then item_list_name_3 end as category_level_2
	 -- category - 3rd level
	 , case when item_list_grp = 'category list' then split_part(item_list_name,'/',4)  end as category_level_3
	 -- category - number of levels - count the '/' in the item list name - the gender is not considered as a category
	 , case when item_list_grp = 'category list' then cast(regexp_count(item_list_name,'/') as varchar) end as category_levels
	 --
	 -- extract story/campaign id
	 , case when item_list_name_2 like '%supercategory%' then item_list_name_2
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

from filter_split
where order_code = '2137670287'

order by order_code, product_id, product_color_code , sap_style_id_with_cv_fallback

/*
--------------------------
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

