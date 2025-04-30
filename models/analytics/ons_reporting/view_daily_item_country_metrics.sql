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
	--  , max(device_category) as device_category
	 , max(application_country) as application_country
	 , max(user_club) as user_club
from {{ ref("dim_ga_sessions") }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
--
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
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
--
and (a.count_item_impressions >0 or a.count_item_clicks >0 or a.count_addtocart >0)
group by 1,2,3,4
)

, orders as (
select order_date
	 , product_id
	 , product_color_code
	 , country_code_backend
	 , cast(count(distinct order_code) as double) as unique_purchases
	 , cast(count(distinct case when is_tracked = true then order_code end) as double) as unique_purchases_tracked
from {{ ref("fct_order_item") }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    order_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    order_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
--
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
	 , coalesce(c.unique_purchases,0) as unique_purchases
	 , coalesce(c.unique_purchases_tracked,0) as unique_purchases_tracked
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
