{{
    config(
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      tags=["starburst","level3","many"],
    )
}}



-- set date variables
-- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}

-- start date depending on whther it's a first or incremental run of the table
{% if is_incremental() %}
     {% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% else %}
     {% set start_date = "'2024-01-01'"  %}
{% endif %}

-- end date
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



with ga_transactions as (
select event_date
     , transaction_id
     , max(session_id) as session_id
from {{ ref('ga_transactions') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1,2
)


select o.order_date
     , cast( at_timezone( with_timezone( o.order_timestamp, 'Europe/Berlin'),  'UTC')as timestamp (6))  as order_timestamp_utc
     , o.order_code
     , cust.hyb_customer_id
     , cust.ga_customer_id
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
     , ga.session_id
     , ga.transaction_id is not null as is_tracked
     , cast(o.amt_pc_2_operative as double) as amt_pc_2_operative
     , cast(o.amt_pc_1_operative as double) as amt_pc_1_operative
     , cast(o.amt_nmv as double) as amt_nmv
     , cast(o.amt_nmv_before_return as double) as amt_nmv_before_return
     , cast(o.qty_items_ordered as double) as qty_items_ordered
     , cast(o.qty_items_sold as double) as qty_items_sold
     , cast(o.amt_discount as double) as amt_discount
     , cast(o.amt_gmv_at_rrp as double) as amt_gmv_at_rrp
     , cast(o.amt_purchasing_costs_net_br as double) as amt_purchasing_costs_net_before_return
     , cast(o.amt_gmv as double) as amt_gmv
     , cast(o.amt_gmv_before_return as double) as amt_gmv_before_return
     --
     -- For the anticipated values, we use prediction up until 42 days after order date - thereafter we take the real value
     , cast(case when o.order_timestamp < date_add('day', -42, current_date) then o.amt_nmv else pr.amt_nmv_prediction end as double) as amt_nmv_anticipated
     , cast(case when o.order_timestamp < date_add('day', -42, current_date) then o.amt_pc_2_operative else pr.amt_pc_2_operative_prediction end as double) as amt_pc_2_operative_anticipated
     , cast(case when o.order_timestamp < date_add('day', -42, current_date) then o.amt_pc_1_operative else pr.amt_pc_1_operative_prediction end as double) as amt_pc_1_operative_anticipated

     , cast(o.amt_pc_2_reported as double) as amt_pc_2_reported
     , cast(o.amt_pc_1_reported as double) as amt_pc_1_reported

     , cast(case when o.order_timestamp < date_add('day', -42, current_date) then o.amt_pc_2_reported else pr.amt_pc_2_reported_prediction end as double) as amt_pc_2_reported_anticipated
     , cast(case when o.order_timestamp < date_add('day', -42, current_date) then o.amt_pc_1_reported else pr.amt_pc_1_reported_prediction end as double) as amt_pc_1_reported_anticipated
     --
from {{ source('dat_core', 'fct_order') }} o
--
left join 
    {{ source('dat_core', 'fct_order_return_prediction') }} pr
on o.order_code = pr.order_code
--
left join
     ga_transactions ga
on o.order_date = ga.event_date
and o.order_code = ga.transaction_id
--
left join 
     {{ source('dat_core', 'dim_customer') }} cust 
on o.customer_id = cust.customer_id
--
where o.order_date between date( {{ start_date }} ) and date( {{ end_date }} )
and o.is_webshop