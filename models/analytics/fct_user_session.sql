{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      incremental_strategy='delete+insert',
      tags=["ga4","starburst","level1"],
	    on_schema_change='append_new_columns',
	    pre_hook=["set role role_onsite"],
	    full_refresh=false
    )
}}




-- SIZE SELECTOR DATA
with size_selector_data as (
select distinct
       event_date
     , session_id
     , sum(qty_open_sizeselector) as unique_sizeselector_opens
     , sum(qty_select_sizeselector) as unique_sizeselector_selects
from {{ source('ga4', 'ga4_product_fact') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
and qty_open_sizeselector > 0
group by 1,2
)



-- LIST DATA - GA4
, list_data as (
select distinct
       event_date
     , session_id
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
     , count(distinct concat(item_list_name, is_luxury)) as unique_list_impressions
     , count(distinct case when select_item_firsthit > list_firsthit then concat(item_list_name, is_luxury) end) as unique_list_clicks
     , count(distinct case when with_addtocart >0 and addtocart_firsthit > list_firsthit then concat(item_list_name, is_luxury) end) as unique_list_addtocarts
     , count(distinct case when with_addtowishlist >0 and addtowishlist_firsthit > list_firsthit then concat(item_list_name, is_luxury) end) as unique_list_addtowishlists
     , count(distinct case when with_transaction >0 and transaction_firsthit > list_firsthit then concat(item_list_name, is_luxury) end) as unique_list_transactions
from {{ source('ga4_staging', 'ga4_productlist_metrics_raw') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
group by 1,2,3
)

-- aggregate the list data to session level
, list_data_agg as (
select distinct
       event_date
     , session_id
     -- total view-to-* metrics
     , sum(unique_list_impressions) as unique_list_impressions
     , sum(unique_list_clicks) as unique_list_clicks
     , sum(unique_list_addtocarts) as unique_list_addtocarts
     , sum(unique_list_addtowishlists) as unique_list_addtowishlists
     , sum(unique_list_transactions) as unique_list_transactions
     -- stories view-to-* metrics
     , sum(case when item_list_grp = 'stories list' then unique_list_impressions end) as unique_list_impressions_stories
     , sum(case when item_list_grp = 'stories list' then unique_list_clicks end) as unique_list_clicks_stories
     , sum(case when item_list_grp = 'stories list' then unique_list_addtocarts end) as unique_list_addtocarts_stories
     , sum(case when item_list_grp = 'stories list' then unique_list_addtowishlists end) as unique_list_addtowishlists_stories
     , sum(case when item_list_grp = 'stories list' then unique_list_transactions end) as unique_list_transactions_stories
     -- category view-to-* metrics
     , sum(case when item_list_grp = 'category list' then unique_list_impressions end) as unique_list_impressions_category
     , sum(case when item_list_grp = 'category list' then unique_list_clicks end) as unique_list_clicks_category
     , sum(case when item_list_grp = 'category list' then unique_list_addtocarts end) as unique_list_addtocarts_category
     , sum(case when item_list_grp = 'category list' then unique_list_addtowishlists end) as unique_list_addtowishlists_category
     , sum(case when item_list_grp = 'category list' then unique_list_transactions end) as unique_list_transactions_category
     -- designer view-to-* metrics
     , sum(case when item_list_grp = 'designer list' then unique_list_impressions end) as unique_list_impressions_designer
     , sum(case when item_list_grp = 'designer list' then unique_list_clicks end) as unique_list_clicks_designer
     , sum(case when item_list_grp = 'designer list' then unique_list_addtocarts end) as unique_list_addtocarts_designer
     , sum(case when item_list_grp = 'designer list' then unique_list_addtowishlists end) as unique_list_addtowishlists_designer
     , sum(case when item_list_grp = 'designer list' then unique_list_transactions end) as unique_list_transactions_designer
     -- search view-to-* metrics - also including 'no search results'
     , sum(case when item_list_grp = 'search list' then unique_list_impressions end) as unique_list_impressions_search
     , sum(case when item_list_grp = 'search list' then unique_list_clicks end) as unique_list_clicks_search
     , sum(case when item_list_grp = 'search list' then unique_list_addtocarts end) as unique_list_addtocarts_search
     , sum(case when item_list_grp = 'search list' then unique_list_addtowishlists end) as unique_list_addtowishlists_search
     , sum(case when item_list_grp = 'search list' then unique_list_transactions end) as unique_list_transactions_search
from list_data
where item_list_grp in ('stories list', 'category list', 'designer list', 'search list')
group by 1,2
)



-- SEARCH DATA - GA4
, search_data as (
select distinct
	     event_date
	   , session_id
     , count(distinct case when regexp_like(search_results,'(?i)^0') then concat(search_results, search_term, search_source) end) as unique_searches
     , count(distinct case when not regexp_like(search_results,'(?i)^0') then concat(search_results, search_term, search_source) end) as unique_searches_no_result
from {{ ref('ga_events_search') }}
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
group by 1,2
)



-- MAIN BASE DATA TABLE
, base_data as (
select distinct
	     a.session_id
	   , a.session_id_adj
	   , max(a.user_id) over w as user_id
	   , min(a.event_date) over w as event_date
 	   -- A2*
 	   , fact.qty_addtocart
     , fact.cnt_addtocart
 	   , fact.qty_addtowishlist
 	   , fact.cnt_addtowishlist
 	   -- HOME
 	   , fact.qty_home
 	   , fact.cnt_campaignclick
 	   , fact.qty_categoryicon_click
 	   , fact.qty_luxurydesignerbanner_click
 	   , fact.qty_designerslider_click
 	   , fact.cnt_productclick_home
 	   -- VIRALITY
 	   , fact.qty_recommendation_visit
 	   , fact.qty_invitation_sent
 	   -- CHECKOUT
 	   , fact.qty_view_shipping
 	   , fact.qty_click_purchase
 	   , fact.qty_purchase
 	   -- FILTER
 	   , fact.qty_apply_filter
     , fact.cnt_apply_filter
     , fact.qty_distinct_productclicks_w_active_filter
     , fact.qty_distinct_productclicks_wo_active_filter
     , fact.qty_distinct_itemid_viewed
     , fact.qty_productclick
     -- SIZE SELECTOR
     , ss.unique_sizeselector_opens
     , ss.unique_sizeselector_selects
	   -- VIEW-TO-*
       -- overall
     , list.unique_list_impressions
     , list.unique_list_clicks
     , list.unique_list_addtocarts
     , list.unique_list_addtowishlists
     , list.unique_list_transactions
       -- stories
     , list.unique_list_impressions_stories
     , list.unique_list_clicks_stories
     , list.unique_list_addtocarts_stories
     , list.unique_list_addtowishlists_stories
     , list.unique_list_transactions_stories
       -- category
     , list.unique_list_impressions_category
     , list.unique_list_clicks_category
     , list.unique_list_addtocarts_category
     , list.unique_list_addtowishlists_category
     , list.unique_list_transactions_category
       -- designer
     , list.unique_list_impressions_designer
     , list.unique_list_clicks_designer
     , list.unique_list_addtocarts_designer
     , list.unique_list_addtowishlists_designer
     , list.unique_list_transactions_designer
       -- search
     , list.unique_list_impressions_search
     , list.unique_list_clicks_search
     , list.unique_list_addtocarts_search
     , list.unique_list_addtowishlists_search
     , list.unique_list_transactions_search
     -- SEARCHES
     , srch.unique_searches
     , srch.unique_searches_no_result
from {{ source('ga4', 'ga4_sessions_dim') }} a
left join 
     {{ source('ga4', 'ga4_sessions_fact') }} fact
on a.event_date = fact.event_date 
and a.session_id = fact.session_id
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    and fact.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    and fact.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
--
left join size_selector_data ss on a.event_date = ss.event_date and a.session_id = ss.session_id
left join list_data_agg list 	  on a.event_date = list.event_date and a.session_id = list.session_id
left join search_data srch      on a.event_date = srch.event_date and a.session_id = srch.session_id
where
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2024-08-01') and {{var("end_dt_1")}}
{% endif %}
and length(a.user_id) > 0
window w as (partition by a.session_id_adj order by a.start_timestamp)
)


-- normalise sessions with filter and purchase
, apply_filter_purchase as (
select session_id_adj
  	 , sum(qty_apply_filter) as sessions_qty_apply_filter
 	   , sum(qty_purchase) as sessions_qty_purchase
from base_data
group by 1
)


-- FINAL TABLE
select distinct
	     a.event_date
	   , a.session_id_adj as session_id
     , a.user_id
	   -- A2*
	   , cast(count(distinct case when qty_addtocart >0 or qty_addtowishlist >0 then a.session_id_adj end) as double) as sessions_w_addto
	   , cast(count(distinct case when qty_addtocart >0 then a.session_id_adj end) as double) as sessions_w_addtocart
     , cast(sum(cnt_addtocart) as double) as count_addtocarts
	   , cast(count(distinct case when qty_addtowishlist >0 then a.session_id_adj end) as double) as sessions_w_addtowishlist
	   -- HOME
	   , cast(sum(qty_home) as double) as sessions_home
	   , cast(count(distinct case when qty_home>0 and
                                     (cnt_campaignclick>0 or
                                      qty_categoryicon_click>0 or
                                      qty_luxurydesignerbanner_click>0 or
                                      qty_designerslider_click>0 or
                                      cnt_productclick_home>0)
                                then a.session_id_adj
                           end) as double) as sessions_w_homefeedclick
	   --  , count(distinct case when qty_home>0 and page_nav in ('home', '/home.htm', '/entrance/index.htm|/home.htm') then session_id_adj end) as sessions_w_homeonly
	   -- VIRALITY
	   , cast(count(distinct case when qty_recommendation_visit >0 then a.session_id_adj end) as double) as sessions_w_invitation_page
	   , cast(count(distinct case when qty_invitation_sent >0 then a.session_id_adj end) as double) as sessions_w_invitation_sent
	   -- CHECKOUT
	   , cast(count(distinct case when qty_view_shipping >0 then a.session_id_adj end) as double) as sessions_w_view_shipping
	   , cast(count(distinct case when qty_click_purchase >0 then a.session_id_adj end) as double) as sessions_w_click_purchase
	   , cast(count(distinct case when qty_purchase >0 then a.session_id_adj end) as double) as sessions_w_purchase
	   -- FILTER
     , cast(count(distinct case when qty_apply_filter >0 then a.session_id_adj end) as double) as sessions_w_apply_filter
     , cast(sum(cnt_apply_filter) as double) as count_apply_filters
       -- count distinct item_id per sessions with apply_filter
     , cast(sum(case when qty_apply_filter >0 then qty_distinct_itemid_viewed end) as double) as unique_product_views_w_apply_filter
       -- count distinct item_id per sessions with no apply_filter
     , cast(sum(case when (qty_apply_filter =0 or qty_apply_filter is null) then qty_distinct_itemid_viewed end) as double) as unique_product_views_wo_apply_filter
     	 -- session metrics with applied filter
     , cast(count(distinct case when qty_apply_filter >0 and qty_productclick >0 then a.session_id_adj end) as double) as sessions_w_productclick_w_apply_filter
     , cast(count(distinct case when qty_apply_filter >0 and qty_addtocart >0 then a.session_id_adj end) as double) as sessions_w_addtocart_w_apply_filter
     , cast(count(distinct case when qty_apply_filter >0 and cnt_addtowishlist >0 then a.session_id_adj end) as double) as sessions_w_addtowishlist_w_apply_filter
     , cast(count(distinct case when sessions_qty_apply_filter >0 and sessions_qty_purchase >0 then a.session_id_adj end) as double) as sessions_w_purchase_w_apply_filter
		   -- session metrics without applied filter
     , cast(count(distinct case when coalesce(sessions_qty_apply_filter,0) =0 and qty_productclick >0 then a.session_id_adj end) as double) as sessions_w_productclick_wo_apply_filter
     , cast(count(distinct case when coalesce(sessions_qty_apply_filter,0) =0 and qty_addtocart >0 then a.session_id_adj end) as double) as sessions_w_addtocart_wo_apply_filter
     , cast(count(distinct case when coalesce(sessions_qty_apply_filter,0) =0 and cnt_addtowishlist >0 then a.session_id_adj end) as double) as sessions_w_addtowishlist_wo_apply_filter
     , cast(count(distinct case when coalesce(sessions_qty_apply_filter,0) =0 and sessions_qty_purchase >0 then a.session_id_adj end) as double) as sessions_w_purchase_wo_apply_filter
	   --
	   -- SIZE SELECTOR	
	   , cast(sum(unique_sizeselector_opens) as double) as unique_sizeselector_opens
	   , cast(sum(unique_sizeselector_selects) as double) as unique_sizeselector_selects
     -- VIEW-TO-*
        -- overall
     , cast(sum(unique_list_impressions) as double) as unique_list_impressions
     , cast(sum(unique_list_clicks) as double) as unique_list_clicks
     , cast(sum(unique_list_addtocarts) as double) as unique_list_addtocarts
     , cast(sum(unique_list_addtowishlists) as double) as unique_list_addtowishlists
     , cast(sum(unique_list_transactions) as double) as unique_list_transactions
        -- stories
     , cast(sum(unique_list_impressions_stories) as double) as unique_list_impressions_stories
     , cast(sum(unique_list_clicks_stories) as double) as unique_list_clicks_stories
     , cast(sum(unique_list_addtocarts_stories) as double) as unique_list_addtocarts_stories
     , cast(sum(unique_list_addtowishlists_stories) as double) as unique_list_addtowishlists_stories
     , cast(sum(unique_list_transactions_stories) as double) as unique_list_transactions_stories
        -- category
     , cast(sum(unique_list_impressions_category) as double) as unique_list_impressions_category
     , cast(sum(unique_list_clicks_category) as double) as unique_list_clicks_category
     , cast(sum(unique_list_addtocarts_category) as double) as unique_list_addtocarts_category
     , cast(sum(unique_list_addtowishlists_category) as double) as unique_list_addtowishlists_category
     , cast(sum(unique_list_transactions_category) as double) as unique_list_transactions_category
        -- designer
     , cast(sum(unique_list_impressions_designer) as double) as unique_list_impressions_designer
     , cast(sum(unique_list_clicks_designer) as double) as unique_list_clicks_designer
     , cast(sum(unique_list_addtocarts_designer) as double) as unique_list_addtocarts_designer
     , cast(sum(unique_list_addtowishlists_designer) as double) as unique_list_addtowishlists_designer
     , cast(sum(unique_list_transactions_designer) as double) as unique_list_transactions_designer
        -- search
     , cast(sum(unique_list_impressions_search) as double) as unique_list_impressions_search
     , cast(sum(unique_list_clicks_search) as double) as unique_list_clicks_search
     , cast(sum(unique_list_addtocarts_search) as double) as unique_list_addtocarts_search
     , cast(sum(unique_list_addtowishlists_search) as double) as unique_list_addtowishlists_search
     , cast(sum(unique_list_transactions_search) as double) as unique_list_transactions_search
     -- SEARCHES
     , cast(sum(unique_searches) as double) as unique_searches
     , cast(sum(unique_searches_no_result) as double) as unique_searches_no_result
from base_data a
left join apply_filter_purchase b on a.session_id_adj = b.session_id_adj
group by 1,2,3