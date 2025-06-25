{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["starburst","level3","many"],
    )
}}



with order_prediction as (
select order_date
     , order_code
     , product_variant_id
     , amt_nmv_prediction
     , amt_pc_2_operative_prediction
     , amt_pc_1_operative_prediction
     , amt_pc_2_reported_prediction
     , amt_pc_1_reported_prediction
     , qty_items_sold as qty_items_sold_prediction
     , qty_items_returned_prediction
from {{ source('dat_core', 'fct_order_item_return_prediction_product_variant') }}
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	order_date between date('2024-01-01') and {{var("end_dt_1")}}
{% endif %}
)


, ga_transactions as (
select distinct
       a.event_date
     , a.transaction_id
     , max(a.session_id) as session_id
from {{ ref('ga_transactions') }} a
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	a.event_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	a.event_date between date('2024-01-01') and {{var("end_dt_1")}}
{% endif %}
--
group by 1,2
)


, order_data as (
select distinct
	  o.order_date
     , cast( at_timezone( with_timezone( o.order_timestamp, 'Europe/Berlin'),  'UTC') as timestamp (6))  as order_timestamp_utc
	, o.order_code
     , cust.hyb_customer_id
     , cust.ga_customer_id
	, o.product_id
     , o.product_color_code
	, i.sap_style_id_with_cv_fallback
     , o.product_variant_id
     , o.country_code as country_code_backend
     , case when o.is_app = true then
                case when o.operating_system = 'ios' then 'app_ios'
                     when o.operating_system = 'android' then 'app_android'
                     else 'app_noplatform'
                end
            else 'web_browser'
       end as application_environment_backend
     , coalesce(o.device,'unknown') as device_backend
     , o.is_cancelled
     , o.is_return_only
	, sum(o.amt_pc_2_operative) as amt_pc_2_operative
     , sum(o.amt_pc_1_operative) as amt_pc_1_operative
	, sum(o.amt_nmv) as amt_nmv
	, sum(o.amt_nmv_before_return) as amt_nmv_before_return
	, sum(o.qty_items_ordered) as qty_items_ordered
	, sum(o.qty_items_sold) as qty_items_sold
     , sum(o.qty_items_returned) as qty_items_returned
     , sum(o.amt_discount) as amt_discount
     , sum(o.amt_gmv_at_rrp) as amt_gmv_at_rrp
     , sum(o.amt_purchasing_costs_net_br) as amt_purchasing_costs_net_before_return
     , sum(o.amt_gmv) as amt_gmv
     , sum(o.amt_gmv_before_return) as amt_gmv_before_return
     --
	-- For the anticipated values, we use prediction up until 40 days after order date - thereafter we take the real value
	, sum(case when o.order_timestamp <  date_add('day',-42, current_date) then o.amt_nmv else pr.amt_nmv_prediction end) as amt_nmv_anticipated
     , sum(case when o.order_timestamp <  date_add('day',-42, current_date) then o.amt_pc_2_operative else pr.amt_pc_2_operative_prediction end) as amt_pc_2_operative_anticipated
     , sum(case when o.order_timestamp <  date_add('day',-42, current_date) then o.amt_pc_1_operative else pr.amt_pc_1_operative_prediction end) as amt_pc_1_operative_anticipated

	, sum(o.amt_pc_2_reported) as amt_pc_2_reported
     , sum(o.amt_pc_1_reported) as amt_pc_1_reported
     , sum(case when o.order_timestamp <  date_add('day',-42, current_date) then o.amt_pc_2_reported else pr.amt_pc_2_reported_prediction end) as amt_pc_2_reported_anticipated
     , sum(case when o.order_timestamp <  date_add('day',-42, current_date) then o.amt_pc_1_reported else pr.amt_pc_1_reported_prediction end) as amt_pc_1_reported_anticipated

     , sum(pr.qty_items_sold_prediction) as qty_items_sold_prediction
     , sum(pr.qty_items_returned_prediction) as qty_items_returned_prediction

     --discount and voucher amount
     , sum(o.amt_nmv_after_discount) as amt_nmv_after_discount
     , sum(o.amt_nmv_at_rrp) as amt_nmv_at_rrp
     , sum(case when (not coalesce(( o.is_return_only ), false)) AND (NOT coalesce(( o.is_undeliverable ), false)) then amt_voucher_percentage_net_br  else null end) as amt_voucher_percentage_net_br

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
left join 
     {{ source('dat_core', 'dim_customer') }} cust 
on o.customer_id = cust.customer_id
--
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
	o.order_date between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
	o.order_date between date('2024-01-01') and {{var("end_dt_1")}}
{% endif %}
--
and o.is_webshop
group by 1,2,3,4,5,6,7,8,9,10,11,12,13,14
)


select o.order_date
     , o.order_timestamp_utc
     , o.order_code
     , o.hyb_customer_id
     , o.ga_customer_id
     , o.product_id
     , o.product_color_code
     , o.sap_style_id_with_cv_fallback
     , o.product_variant_id
     , o.country_code_backend
     , o.application_environment_backend
     , o.device_backend
     , o.is_cancelled
     , o.is_return_only
     , ga.session_id
     , ga.transaction_id is not null as is_tracked
     , cast(o.amt_pc_2_operative as double) as amt_pc_2_operative
     , cast(o.amt_pc_1_operative as double) as amt_pc_1_operative
     , cast(o.amt_nmv as double) as amt_nmv
     , cast(o.amt_nmv_before_return as double) as amt_nmv_before_return
     , cast(o.qty_items_ordered as double) as qty_items_ordered
     , cast(o.qty_items_sold as double) as qty_items_sold
     , cast(o.qty_items_returned as double) as qty_items_returned
     , cast(o.amt_discount as double) as amt_discount
     , cast(o.amt_gmv_at_rrp as double) as amt_gmv_at_rrp
     , cast(o.amt_purchasing_costs_net_before_return as double) as amt_purchasing_costs_net_before_return
     , cast(o.amt_gmv as double) as amt_gmv
     , cast(o.amt_gmv_before_return as double) as amt_gmv_before_return
     , cast(o.amt_nmv_anticipated as double) as amt_nmv_anticipated
     , cast(o.amt_pc_2_operative_anticipated as double) as amt_pc_2_operative_anticipated
     , cast(o.amt_pc_1_operative_anticipated as double) as amt_pc_1_operative_anticipated
     , cast(o.amt_pc_2_reported as double) as amt_pc_2_reported 
     , cast(o.amt_pc_1_reported  as double) as amt_pc_1_reported 
     , cast(o.amt_pc_2_reported_anticipated as double) as amt_pc_2_reported_anticipated
     , cast(o.amt_pc_1_reported_anticipated as double) as amt_pc_1_reported_anticipated
     , cast(o.qty_items_sold_prediction as double) as qty_items_sold_prediction
     , cast(o.qty_items_returned_prediction as double) as qty_items_returned_prediction
     , cast(o.amt_nmv_after_discount as double) as amt_nmv_after_discount
     , cast(o.amt_nmv_at_rrp as double) as amt_nmv_at_rrp
     , cast((o.amt_nmv_at_rrp-o.amt_nmv_after_discount) as double) as amt_discount_net
     , cast(o.amt_voucher_percentage_net_br as double) as amt_voucher_percentage_net_br
     , cast(((o.amt_nmv_at_rrp-o.amt_nmv_after_discount)+o.amt_voucher_percentage_net_br) as double) as amt_discount_plus_voucher
from order_data o
left join
     ga_transactions ga
on o.order_date = ga.event_date
and o.order_code = ga.transaction_id