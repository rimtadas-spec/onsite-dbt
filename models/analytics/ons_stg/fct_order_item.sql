{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["starburst","level3"],
    )
}}



with order_prediction as (
select order_date
     , order_code
     , product_variant_id
     , amt_nmv_prediction
     , amt_pc_2_prediction
from {{ source('dat_core', 'fct_order_item_return_prediction_product_variant') }}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	order_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
)


, order_data as (
select distinct
	  o.order_date
     , cast ( at_timezone ( with_timezone (o.order_timestamp, 'Europe/Berlin'),  'UTC') as timestamp (6))  as order_timestamp_utc
	, o.order_code
	, o.product_id
     , o.product_color_code
	, i.sap_style_id_with_cv_fallback
     , case when o.is_app = true then
                case when o.operating_system = 'ios' then 'app_ios'
                     when o.operating_system = 'android' then 'app_android'
                     else 'app_noplatform'
                end
            else 'web_browser'
       end as application_environment
     , coalesce(o.device,'unknown') as device
     , o.is_cancelled
     , o.is_return_only
	, sum(o.amt_pc_2) as amt_pc_2
	, sum(o.amt_nmv) as amt_nmv
	, sum(o.amt_nmv_before_return) as amt_nmv_before_return
	, sum(o.qty_items_ordered) as qty_items_ordered
	, sum(o.qty_items_sold) as qty_items_sold
     --
	-- For the anticipated values, we use prediction up until 40 days after order date - thereafter we take the real value
	, sum(case when o.order_timestamp <  date_add('day',-42, current_date) then o.amt_nmv
		      else pr.amt_nmv_prediction
           end) as amt_anticipated_nmv
     , sum(case when o.order_timestamp <  date_add('day',-42, current_date) then o.amt_pc_2
    	 	      else pr.amt_pc_2_prediction
           end) as amt_pc_2_anticipated
     --
from {{ source('dat_core', 'fct_order_item') }} o
--
left join
     order_prediction pr
on o.order_code = pr.order_code 
and o.product_variant_id = pr.product_variant_id
--
left join
     {{ source('dat_core', 'dim_product_item') }} i
on o.product_variant_id = i.product_variant_id
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	o.order_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
and o.is_webshop
group by 1,2,3,4,5,6,7,8,9,10
)


-- , ga_sessions as (
-- select event_date
-- 	, session_id
--      , case when regexp_like(application_environment, '(?i)app_i') then 'app_ios' else lower(application_environment) end as application_environment
-- from {{ ref('dim_ga_sessions') }}
-- --
-- where 
-- -- adapt the date period depending on whether the load is incremental or not
-- {% if is_incremental() %}
-- 	event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
-- {% else %}
-- 	event_date between date('2024-09-16') and {{var("end_dt_1")}}
-- {% endif %}
-- --
-- )


, ga_transactions as (
select distinct
       a.event_date
     , a.session_id
     , a.transaction_id
     -- , b.application_environment
from {{ ref('ga_transactions') }} a
-- left join
--      ga_sessions b
-- on a.event_date = b.event_date 
-- and a.session_id = b.session_id
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
--
)


select o.order_date
     , o.order_timestamp_utc
     , o.order_code
     , o.product_id
     , o.product_color_code
     , o.sap_style_id_with_cv_fallback
     , ga.session_id
     , o.application_environment as application_environment_backend
     , o.device as device_backend
     , ga.transaction_id is not null as is_tracked
     , o.is_cancelled
     , o.is_return_only
     , cast(o.amt_pc_2 as double) as amt_pc_2
     , cast(o.amt_nmv as double) as amt_nmv
     , cast(o.amt_nmv_before_return as double) as amt_nmv_before_return
     , cast(o.qty_items_ordered as double) as qty_items_ordered
     , cast(o.qty_items_sold as double) as qty_items_sold
     , cast(o.amt_anticipated_nmv as double) as amt_anticipated_nmv
     , cast(o.amt_pc_2_anticipated as double) as amt_pc_2_anticipated
from order_data o
left join
     ga_transactions ga
on o.order_date = ga.event_date
and o.order_code = ga.transaction_id