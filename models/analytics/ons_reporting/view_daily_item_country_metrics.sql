{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level4"],
    )
}}


with dim_sessions as (
select event_date
	 , session_id
	 , max(application_environment) as application_environment
	 , max(application_country) as application_country
	 , max(user_club) as user_club
from {{ ref("dim_ga_sessions") }}
where event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
group by 1,2
)

, engagement_agg as (
select a.event_date
	 , a.product_id
	 , a.product_color_code
	 , b.application_country
	 , cast(count(distinct case when a.count_item_impressions >0 then a.session_id_adj end) as double) as unique_impressions
	 , cast(count(distinct case when a.count_item_clicks >0 then a.session_id_adj end) as double) as unique_clicks
	 , cast(count(distinct case when a.count_addtocart >0 then a.session_id_adj end) as double) as unique_addtocarts
from {{ ref("fct_session_item") }} a
left join dim_sessions b on a.event_date = b.event_date and a.session_id = b.session_id
where a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
and (a.count_item_impressions >0 or a.count_item_clicks >0 or a.count_addtocart >0)
group by 1,2,3,4
)

, orders as (
select order_date
	 , product_id
	 , product_color_code
	 , country_code_backend
	 --
	 , cast(sum(qty_items_ordered) as double) as qty_items_ordered
	 , cast(sum(qty_items_returned) as double) as qty_items_returned
	 , cast(sum(qty_items_sold) as double) as qty_items_sold
	 --
	 , cast(sum(case when is_tracked = true then qty_items_ordered end) as double) as qty_items_ordered_tracked
	 , cast(sum(case when is_tracked = true then qty_items_returned end) as double) as qty_items_returned_tracked
	 , cast(sum(case when is_tracked = true then qty_items_sold end) as double) as qty_items_sold_tracked
	 --
	 , cast(sum(qty_items_sold_prediction) as double) as qty_items_sold_prediction
	 , cast(sum(qty_items_returned_prediction) as decimal) as qty_items_returned_prediction
	 --
	 , cast(sum(case when order_timestamp_utc < date_add('day',-42, current_date) then cast(qty_items_returned as double) 
	 				 else cast(qty_items_returned_prediction as double) / cast(nullif(qty_items_sold_prediction,0) as double) * qty_items_sold
				end) 
			as decimal) as qty_items_returned_anticipated
	 --
from {{ ref("fct_order_item") }}
where order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
group by 1,2,3,4
)

-- create item base
, base as (
select event_date, product_id, product_color_code, application_country 
from (
	  select event_date, product_id, product_color_code, application_country from engagement_agg group by 1,2,3,4
	  union all
	  select order_date as event_date, product_id, product_color_code, country_code_backend as application_country from orders group by 1,2,3,4
	 ) group by 1,2,3,4
)

-- final table
select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.event_date
     , a.product_id
     , a.product_color_code
     , a.application_country
	 --
     , coalesce(b.unique_impressions,0) as unique_impressions
     , coalesce(b.unique_clicks,0) as unique_clicks
     , coalesce(b.unique_addtocarts,0) as unique_addtocarts
	 --
	 , coalesce(c.qty_items_ordered,0) as qty_items_ordered
	 , coalesce(c.qty_items_returned,0) as qty_items_returned
	 , coalesce(c.qty_items_sold,0) as qty_items_sold
	 --
	 , coalesce(c.qty_items_ordered_tracked,0) as qty_items_ordered_tracked
	 , coalesce(c.qty_items_returned_tracked,0) as qty_items_returned_tracked
	 , coalesce(c.qty_items_sold_tracked,0) as qty_items_sold_tracked
	 --
	 , coalesce(c.qty_items_sold_prediction,0) as qty_items_sold_prediction
	 , coalesce(c.qty_items_returned_prediction,0) as qty_items_returned_prediction
	 --
from base a
--
left join 
	 engagement_agg b 
on a.event_date = b.event_date 
and a.product_id = b.product_id 
and coalesce(a.product_color_code,'999') = coalesce(b.product_color_code,'999') -- the coalesce is to force join the engagement events from '/cart.htm' where we currently don't track this parameter
and a.application_country = b.application_country
--
left join orders c
on a.event_date = c.order_date 
and a.product_id = c.product_id 
and a.product_color_code = c.product_color_code 
and a.application_country = c.country_code_backend
