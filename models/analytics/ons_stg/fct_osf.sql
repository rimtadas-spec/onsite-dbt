{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level3","once","many"],
    )
}}



-- 1.
-- CREATE SELECT VIEW ITEM BASE
-- takes all select_item events and the view_item events that don't have a select_item event (normally this happens when users use the colour selector)
--

-- get select_item data
with select_item as (
select event_name
     , event_date
     , session_id
     , event_timestamp_utc
     , item_id
     , item_list_name
     , item_list_index
     , gender as item_list_gender
     , is_luxury as item_list_is_luxury
     , coalesce(active_filter,'undefined') as active_filter
     , active_filter_flag
from {{ ref('ga_events_select_item') }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and date('2024-09-30')
{% endif %}
--
and session_id is not null
and item_id is not null
)

-- get view_item data
, view_item as (
select event_name
     , event_date
     , session_id
     , event_timestamp_utc
     , item_id
from {{ ref('ga_events') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and date('2024-09-30')
{% endif %}
--
and event_name = 'view_item'
and session_id is not null
-- only events that have a correctly formatted item_id
and regexp_like(item_id,'^\d+$|^\d+__')
)

-- combine the select_item and view_item data
, select_view_item as (
select event_name
     , event_date
     , session_id
     , event_timestamp_utc
     , item_id
from select_item
union all
select * 
from view_item
)

-- identify the view_item events that don't have a select_item before them
, view_item_wo_select_item as (
select event_name
     , event_date
     , session_id
     , event_timestamp_utc
     , item_id
     , null as item_list_name
     , null as item_list_index
     , null as item_list_gender
     , null as item_list_is_luxury
     , 'undefined' as active_filter
     , false as active_filter_flag
from (
      select *
           , coalesce(lag(event_name,1) over (partition by event_date, session_id, item_id order by event_timestamp_utc), event_name) as lag_event_name
      from select_view_item
     )
where event_name = 'view_item' 
and lag_event_name != 'select_item'
)

-- create item_view base data - consisting of select_item events and view_item events that didn't have a select_item event
, view_item_base as (
select *
     , lead(event_timestamp_utc,1) over (partition by event_date, session_id, item_id order by event_timestamp_utc) as next_event_timestamp_utc
     , try(split(item_id,'__')[1]) as product_id
     , try(split(item_id,'__')[2]) as product_color_code
from (
      select * from select_item 
      union all
      select * from view_item_wo_select_item
	 )
)

-- 1. END
--------------------




-- 2.
-- CREATE SELECT VIEW ITEM BASE WITH PDP ENGAGEMENT
-- extracts the pdp engagment data and appends it to the table from step 1.
--

-- get the relevant pdp engagement events
, pdp_engagement as (
select event_date
     , event_timestamp_utc
     , event_name
     , session_id
     , item_id
from {{ ref('ga_events') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and date('2024-09-30')
{% endif %}
--
and (
     (event_name in ('open_size_selector','select_size_from_selector','add_to_cart') and regexp_like(page_screen, 'product detail|\/product\.htm|\/cart_success\.htm'))
     or
     (event_name = 'add_to_wishlist' and regexp_like(page_screen, 'product detail|\/product\.htm')) -- this is ceparate in order to exclude the a2w events on the cart_success page
    )
and item_id is not null 
)


-- join the pdp engagement data to the view item base
, view_item_base_w_engagement as (
select distinct
       a.*
     , count(case when b.event_name = 'open_size_selector' then b.event_timestamp_utc end) over w as count_open_sizeselector
     , count(case when b.event_name = 'select_size_from_selector' then b.event_timestamp_utc end) over w as count_select_sizeselector
     , count(case when b.event_name = 'add_to_cart' then b.event_timestamp_utc end) over w as count_addtocarts
from view_item_base a
left join
     pdp_engagement b
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.item_id = b.item_id
and b.event_timestamp_utc between a.event_timestamp_utc and coalesce(a.next_event_timestamp_utc, date('2099-01-01'))
window w as (partition by a.event_name, a.session_id, a.event_timestamp_utc, a.item_id)
)

-- 2. END
--------------------




-- 3.
-- PREPARE PRODUCT SIZE ATTRIBUTES
-- extracts product details and the unisex_mapping data and joins it together
--


-- product data
, dim_product_item as (
     -- legacy colour codes
select distinct
	  product_id
     , product_color_code
 	-- normalise gender to list naming
	, case when is_women and is_men then 'unisex'
            when is_women then 'women'
            when is_men then 'men'
            when is_boys or is_girls or is_babies then 'kids'
            else 'unknown'
       end as item_gender
	, replace(product_size_code,'O.CUP','O_CUP') as product_size_code
from {{ source('dat_core', 'dim_product_item') }}

union distinct

     -- sap colour codes
select distinct
	  product_id
     , sap_style_id_with_cv_fallback as product_color_code
 	-- normalise gender to list naming
	, case when is_women and is_men then 'unisex'
            when is_women then 'women'
            when is_men then 'men'
            when is_boys or is_girls or is_babies then 'kids'
            else 'unknown'
       end as item_gender
	, replace(product_size_code,'O.CUP','O_CUP') as product_size_code
from {{ source('dat_core', 'dim_product_item') }}
where length(sap_style_id_with_cv_fallback) > 0
)


-- unisex mapping from json - https://gitlab.com/bestsecret/webshop/catalog/recommendation/size-recommender-service/-/blob/main/scripts/customer_profile/unisex_mapping.json?ref_type=heads
-- file is flattened into a table - https://gitlab.com/bestsecret/onsiteanlytics/onsite-analytics/-/blob/main/tickets/WA-1890%20-%20OSF%20-%20Size%20Recommender%20Effect/JSON%20file%20to%20BQ.ipynb?ref_type=heads
-- the table is manually copied to starburst as a statig lookup with a create or replace statement - bigquery.aa_playground.unisex_mapping -> iceberg.ons_analytics_sandbox.unisex_mapping
, unisex_mapping as (
select distinct
       product_size_code
     , lower(cast(array_join(array_agg(distinct product_size_attribute order by product_size_attribute),',') as varchar)) as product_size_attributes
from {{ source('ons_analytics_sandbox', 'unisex_mapping') }}
group by 1
)


--get product dimension data and appaned unisex mapping to it
, product_size_attributes as (
select distinct
	  a.product_id
     , a.product_color_code
	, a.item_gender
	, b.product_size_attributes
from dim_product_item a
left join
	unisex_mapping b
on a.product_size_code = b.product_size_code
)

-- 3. END
--------------------




-- 4.
-- CREATE NORMALISED SESSION DATA
-- extracts session dimension table and size profile table and joine them togehter
--

, dim_ga_sessions as (
select a.event_date
     , a.session_id
     , b.women_shoe_size
     , b.women_overall
     , b.women_width
     , b.women_length
     , b.men_shoe_size
     , b.men_overall
     , b.men_width
     , b.men_length
from (
      select event_date
           , session_id
           , max(user_id) as user_id -- need this only to match the size profiles to the session - after that it can be dropped
      from {{ ref('dim_ga_sessions') }}
      where
      -- adapt the date period depending on whether the load is incremental or not
      {% if is_incremental() %}
          event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
      {% else %}
          event_date between date('2024-09-16') and date('2024-09-30')
      {% endif %}
      --
      group by 1,2
     ) a
left join 
     {{ ref('dim_user_size_profile') }} b
on a.event_date = b.message_date 
and a.user_id = b.user_id
)

-- 4. END
--------------------




-- 5.
-- FINAL DATA OUTPUT
-- join all data together and calculate necessary fields for reporting
--

-- append sessions dimensions, size attributes and availability to engagement data
select distinct
       a.event_date
     , a.session_id
     , a.product_id
     , a.product_color_code
     , a.item_list_name
     , a.item_list_is_luxury
     -- filter flags
     , a.active_filter_flag as with_active_filter
     , regexp_like(active_filter,'size') as with_active_any_size_filter
     , regexp_like(active_filter,'\bsize') as with_active_size_filter
     , regexp_like(active_filter,'\bmysize') as with_active_mysize_filter
     --
     -- create a flag to identify whether each select_item/view event has a size recommender profile
     	-- 0. combine list and item gender - prioritising list gender
     	-- 1. if there is no selected filter or the selected filter is not size or mysize
     	-- 2. match women with women attribute flags; men with men attribute flags; unisex with wither women or men attribute flags
     	-- 3. else is false
     , case when not regexp_like(a.active_filter,'size') then
     			case when coalesce(a.item_list_gender, c.item_gender) = 'women' and
     				 	  (
     				 	   (regexp_like(c.product_size_attributes,'(?i)overall')   and b.women_overall   = true) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)length')    and b.women_length    = true) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)width')     and b.women_width     = true) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)shoe_size') and b.women_shoe_size = true)
       				 	  )
       				 then true
       				 when coalesce(a.item_list_gender, c.item_gender) = 'men' and
     				 	  (
     				 	   (regexp_like(c.product_size_attributes,'(?i)overall')   and b.men_overall   = true) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)length')    and b.men_length    = true) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)width')     and b.men_width     = true) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)shoe_size') and b.men_shoe_size = true)
       				 	  )
       				 then true
       				 when coalesce(a.item_list_gender, c.item_gender) = 'unisex' and
     				 	  (
     				 	   (regexp_like(c.product_size_attributes,'(?i)overall')   and (b.women_overall = true or b.men_overall = true)) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)length')    and (b.women_overall = true or b.men_overall = true)) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)width')     and (b.women_overall = true or b.men_overall = true)) or
       				 	   (regexp_like(c.product_size_attributes,'(?i)shoe_size') and (b.women_overall = true or b.men_overall = true))
       				 	  )
       				 then true
       				 else false
     			end
            else false
       end as with_size_recommender_profile
     , cast(sum(a.count_open_sizeselector) as double) as count_open_sizeselector
     , cast(sum(a.count_select_sizeselector) as double) as count_select_sizeselector
     , cast(sum(a.count_addtocarts) as double) as count_addtocarts
from view_item_base_w_engagement a
left join dim_ga_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
left join product_size_attributes c on a.product_id = c.product_id and a.product_color_code = c.product_color_code
group by 1,2,3,4,5,6,7,8,9,10,11

-- 5. END
--------------------