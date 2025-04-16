{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["level4"],
    )
}}


with dim_sessions as (
select event_date
	 , session_id_adj
	 , application_country
from {{ ref("dim_user_session") }}
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
)

, engagement_agg as (
select b.event_date
	 , a.product_id
	 , a.product_color_code
	 , b.application_country
	 , cast(count(distinct case when a.count_item_impressions >0 then a.session_id_adj end) as double) as unique_impressions
	 , cast(count(distinct case when a.count_item_clicks >0 then a.session_id_adj end) as double) as unique_clicks
	 , cast(count(distinct case when a.count_addtocart >0 then a.session_id_adj end) as double) as unique_addtocarts
from {{ ref("fct_session_item") }} a
left join dim_sessions b on a.session_id_adj = b.session_id_adj
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    a.event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    a.event_date between date('2025-04-01') and date('2025-04-02')
{% endif %}
--
and (a.count_item_impressions >0 or a.count_item_clicks >0 or a.count_addtocart >0)
and a.session_id is not null
group by 1,2,3,4
)

, orders as (
select order_date
	 , product_id
	 , product_color_code
	 , country_code_backend
	 , cast(count(distinct order_code) as double) as count_orders
	 , cast(count(distinct case when is_tracked = true then order_code end) as double) as count_tracked_orders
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

select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     --
     , a.*
	 , coalesce(b.count_orders,0) as count_orders
	 , coalesce(b.count_tracked_orders,0) as count_tracked_orders
from engagement_agg a
left join orders b on a.event_date = b.order_date and a.product_id = b.product_id and a.product_color_code = b.product_color_code and a.application_country = b.country_code_backend