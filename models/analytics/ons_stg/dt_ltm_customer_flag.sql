

{{
    config(
      materialized='incremental',
      unique_key='report_date',
      properties={"partitioning": "ARRAY['report_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level0"],
	    on_schema_change='append_new_columns',
    )
}}

-- set script variables
{% set start_date = var("start_dt_43") %}
{% set end_date = var("end_dt_1") %}

WITH 
dim_dt as (
select report_date
from {{ source('dat_core', 'dim_date') }}
where report_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 1
),
buyer_base as (
select hyb_customer_id, ga_customer_id
from {{ source('dat_core', 'fct_customer_first_cohort') }}
where cohort_timestamp is not null
and hyb_customer_id is not null
group by 1,2
)
,
base AS (
    SELECT 
        c.hyb_customer_id, 
        c.ga_customer_id,
        dt.report_date
    FROM 
        buyer_base AS c
    CROSS JOIN 
        dim_dt AS dt
    GROUP BY 
        1,2,3
),

order_base AS (
    SELECT 
        hyb_customer_id, 
        order_date
  FROM 
        {{ source('dat_core', 'fct_order') }} a
        inner join
        {{ source('dat_core', 'dim_customer') }} b
        on a.customer_id = b.customer_id
    and 
        order_date BETWEEN date( {{ start_date }} ) - INTERVAL '365' day and date( {{ end_date }} )
        AND is_webshop
        AND NOT is_cancelled
    GROUP BY 
        1,2
)
SELECT 
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
    a.hyb_customer_id,
    a.ga_customer_id,
    a.report_date, 
    case when b.order_date is null then 'old customer' else 'ltm customer' end as customer_type
FROM 
    base AS a
LEFT JOIN 
    order_base AS b
ON 
    a.hyb_customer_id = b.hyb_customer_id
    AND b.order_date <= a.report_date 
    AND b.order_date > a.report_date - INTERVAL '365' day
    where a.report_date between date( {{ start_date }} ) and date( {{ end_date }} )
GROUP BY 
    1,2,3,4,5