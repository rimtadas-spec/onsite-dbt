{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level4","many"],
    )
}}



-- set date variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -4 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
{% set date_43    = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}



with dim_sessions as (
select event_date
	 , session_id
	 , max(application_environment) as application_environment
	 , max(application_country) as application_country
from {{ ref("dim_ga_sessions") }}
where  event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)

, engagement_agg as (
select a.event_date
	 , a.product_id
	 , a.product_color_code
	 , b.application_country
     , case when first_item_impression_list is null then 'undefined'
     -- known PLPs
        when split_part(first_item_impression_list,'/',2) = 'campaigns' then 'stories list'
        when split_part(first_item_impression_list,'/',2) = 'designers' then 'designer list'
        when split_part(first_item_impression_list,'/',2) = 'search results' then 'search list'
        when split_part(first_item_impression_list,'/',2) like '%diamond%' then 'diamond article list'
        when (coalesce(split_part(first_item_impression_list,'/',2), split_part(first_item_impression_list,'/',1))) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category list' 
        else 'other'
        end as first_item_impression_list_type

	 , cast(count(distinct case when a.count_item_impressions >0 then a.session_id_adj end) as double) as unique_impressions
	 , cast(count(distinct case when a.count_item_clicks >0 then a.session_id_adj end) as double) as unique_clicks
	 , cast(count(distinct case when a.count_view_item >0 then a.session_id_adj end) as double) as unique_item_view
	 , cast(count(distinct case when a.count_addtocart >0 then a.session_id_adj end) as double) as unique_addtocarts
	 , cast(count(distinct case when a.count_addtowishlist >0 then a.session_id_adj end) as double) as unique_addtowishlist
	 , cast(count(distinct case when a.count_notify_me >0 then a.session_id_adj end) as double) as unique_notify_me
from {{ ref("fct_session_item") }} a
left join dim_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
where  a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and (a.count_item_impressions >0 or a.count_item_clicks >0 or a.count_addtocart >0)
group by 1,2,3,4,5
)
/*
, orders as (
select order_date
	 , product_id
	 , sap_style_id_with_cv_fallback as product_color_code
	 , country_code_backend as application_country
	 --
	 , sum(qty_items_ordered) as qty_items_ordered
	 , sum(qty_items_returned) as qty_items_returned
	 , sum(qty_items_sold) as qty_items_sold
	 --
	 , sum(case when is_tracked = true then qty_items_ordered end) as qty_items_ordered_tracked
	 , sum(case when is_tracked = true then qty_items_returned end) as qty_items_returned_tracked
	 , sum(case when is_tracked = true then qty_items_sold end) as qty_items_sold_tracked
	 --
	 , sum(qty_items_sold_prediction) as qty_items_sold_prediction
	 , sum(qty_items_returned_prediction) as qty_items_returned_prediction
	 --
	 , cast(sum(case when order_timestamp_utc < date_add('day',-42, current_date) then qty_items_returned
	 	   			 else qty_items_returned_prediction / nullif(qty_items_sold_prediction,0) * qty_items_sold
		   		end) 
			as double) as qty_items_returned_anticipated
	 --
from {{ ref("fct_order_item") }}
where  order_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2,3,4
)

-- create item base
, base as (
select event_date, product_id, product_color_code, application_country 
from (
	  select event_date, product_id, product_color_code, application_country from engagement_agg group by 1,2,3,4
	  union all
	  select order_date as event_date, product_id, product_color_code, application_country from orders group by 1,2,3,4
	 ) group by 1,2,3,4
)*/

-- pull extrapolation data
, extrapolation_data as (
select login_date
	 , customer_country_code
	 , share_tracked
from {{ ref("dt_extrapolation_factor_daily_country") }}
where login_date between date( {{ start_date }} ) and date( {{ end_date }} )
)


-- final table
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.event_date
     , a.product_id
     , a.product_color_code
     , a.application_country
     , a.first_item_impression_list_type as first_product_impression_list_type
	 /*
     , coalesce(a.unique_impressions,0) as unique_impressions
     , coalesce(a.unique_clicks,0) as unique_clicks
     , coalesce(a.unique_item_view,0) as unique_item_view
     , coalesce(a.unique_addtocarts,0) as unique_addtocarts
     , coalesce(a.unique_addtowishlist,0) as unique_addtowishlist
     , coalesce(a.unique_notify_me,0) as unique_notify_me
	
	 , coalesce(o.qty_items_ordered,0) as count_items_ordered
	 , coalesce(o.qty_items_returned,0) as count_items_returned
	 , coalesce(o.qty_items_sold,0) as count_items_sold
	 
	 , coalesce(o.qty_items_ordered_tracked,0) as count_items_ordered_tracked
	 , coalesce(o.qty_items_returned_tracked,0) as count_items_returned_tracked
	 , coalesce(o.qty_items_sold_tracked,0) as count_items_sold_tracked
	 
	 , coalesce(o.qty_items_sold_prediction,0) as count_items_sold_prediction
	 , coalesce(o.qty_items_returned_prediction,0) as count_items_returned_prediction
	 
	 , coalesce(o.qty_items_returned_anticipated,0) as count_items_returned_anticipated
     */
	 -- calculate extrapolated metrics
	 -- if the source metric or the share_tracked are 0, then make the extrapolated the same as the source, else calculate the extrapolation
	 -- this avoids any NaN or infinity results in the final data
	 	-- impressions
     , case when coalesce(a.unique_impressions,0) = 0 or coalesce(i.share_tracked,0) = 0  then coalesce(a.unique_impressions,0)
	 		else coalesce(a.unique_impressions,0) / coalesce(i.share_tracked,0) 
	   end as unique_product_impressions_extrapolated
	   /*
	   	-- clicks
     , case when coalesce(a.unique_clicks,0) = 0 or coalesce(i.share_tracked,0) = 0 then coalesce(a.unique_clicks,0)
	 		else coalesce(a.unique_clicks,0) / coalesce(i.share_tracked,0) 
	   end as unique_clicks_extrapolated
	   */
	   	-- item_view
     , case when coalesce(a.unique_item_view,0) = 0 or coalesce(i.share_tracked,0) = 0 then coalesce(a.unique_item_view,0)
	 		else coalesce(a.unique_item_view,0) / coalesce(i.share_tracked,0) 
	   end as unique_product_views_extrapolated
	   	-- addtocart
     , case when coalesce(a.unique_addtocarts,0) = 0 or coalesce(i.share_tracked,0) = 0 then coalesce(a.unique_addtocarts,0)
	 		else coalesce(a.unique_addtocarts,0) / coalesce(i.share_tracked,0) 
	   end as unique_cart_additions_extrapolated
	   	-- addtowishlist
     , case when coalesce(a.unique_addtowishlist,0) = 0 or coalesce(i.share_tracked,0) = 0 then coalesce(a.unique_addtowishlist,0)
	 		else coalesce(a.unique_addtowishlist,0) / coalesce(i.share_tracked,0) 
	   end as unique_wishlist_additions_extrapolated
	   	-- notify_me
     , case when coalesce(a.unique_notify_me,0) = 0 or coalesce(i.share_tracked,0) = 0 then coalesce(a.unique_notify_me,0)
	 		else coalesce(a.unique_notify_me,0) / coalesce(i.share_tracked,0) 
	   end as unique_notify_me_requests_extrapolated
	 --
from 
	 engagement_agg a
     /*
on a.event_date = e.event_date 
and a.product_id = e.product_id 
and coalesce(a.product_color_code,'999') = coalesce(a.product_color_code,'999') -- the coalesce is to force join the engagement events from '/cart.htm' where we currently don't track this parameter
and a.application_country = e.application_country
--
*/
/*
left join 
	 orders o
on a.event_date = o.order_date 
and a.product_id = o.product_id
and coalesce(a.product_color_code,'999') = coalesce(o.product_color_code,'999') -- the coalesce is to force join the engagement events from '/cart.htm' where we currently don't track this parameter
and a.application_country = o.application_country
--
*/
left join
	 extrapolation_data i
on a.event_date = i.login_date
and a.application_country = i.customer_country_code