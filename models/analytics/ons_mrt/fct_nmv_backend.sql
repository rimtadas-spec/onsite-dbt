
{{
    config(
      materialized='incremental',
      unique_key='order_date',
      properties={"partitioning": "ARRAY['order_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level4"],
	    on_schema_change='append_new_columns',
    )
}}



-- set script variables
{% set start_date = var("start_dt_43") %}
{% set end_date = var("end_dt_1") %}



WITH 
dat_core_accounts AS (
    SELECT 
        a.customer_id
        , a.ga_customer_id
        , a.hyb_customer_id
        , a.customer_country_code
        , customer_registration_initiation_timestamp
        , customer_activation_timestamp
        ,  CASE
        WHEN customer_subchannel_mapped = 'viral' THEN 'viral'
        WHEN customer_subchannel_mapped IN ('facebook', 'snapchat', 'youtube', 'pinterest', 'tiktok', 'instagram') THEN 'paid_social'
        ELSE 'others'
          END AS customer_marketing_channel
        , is_activated_account
        , b.cohort_timestamp
        , is_newsletter_daily 
        , is_newsletter_weekly 
        , is_newsletter_special 
    FROM {{ source('dat_core', 'dim_customer') }} a
    LEFT JOIN (
        SELECT 
            hyb_customer_id
            , MIN(cohort_timestamp) AS cohort_timestamp
        FROM {{ source('dat_core', 'fct_customer_first_cohort') }}
        WHERE cohort_timestamp IS NOT NULL
        GROUP BY 1
    ) b ON a.hyb_customer_id = b.hyb_customer_id
),
inviter_flag as 
(
    select inviter_hyb_customer_id, min(date(customer_created_webshop)) as first_invitee_date
    from  {{ source('dat_core', 'dim_customer') }} 
    where inviter_hyb_customer_id is not null
    group by 1
),
cust_data AS (
    SELECT 
        a.*
    FROM {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
    WHERE report_date between date( {{ start_date }} ) and date( {{ end_date }} )
),

backend_nmv AS (
    SELECT 
        order_date
        , hyb_customer_id
        , count(distinct case when lower(application_environment_backend) like '%app%' then hyb_customer_id end) as with_app
        , count(distinct case when lower(application_environment_backend) like '%web%' then hyb_customer_id end) as with_web
        , SUM(case when NOT is_return_only then amt_nmv_anticipated end) AS amt_nmv_anticipated
        , SUM(case when NOT is_return_only then amt_pc_2_reported_anticipated end) AS amt_pc_2_reported_anticipated
        , SUM(amt_nmv_before_return) AS amt_nmv_before_return
        , COUNT(DISTINCT order_code) AS orders
        , SUM(qty_items_ordered) AS qty_items_ordered
        , SUM(qty_items_sold) AS qty_items_sold
    FROM {{ ref('fct_order_item') }}
    WHERE order_date between date( {{ start_date }} ) and date( {{ end_date }} )
    AND NOT is_cancelled
    --AND NOT is_return_only
    GROUP BY 1, 2
),
final_base as (
SELECT distinct
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
    , a.order_date
    , a.hyb_customer_id
    , a.with_app
    , a.with_web
    , a.amt_nmv_anticipated
    , a.amt_pc_2_reported_anticipated
    , a.amt_nmv_before_return
    , a.orders
    , a.qty_items_ordered
    , a.qty_items_sold
    , acc.customer_country_code
    , acc.customer_registration_initiation_timestamp
    , DATE_DIFF('day', DATE(customer_registration_initiation_timestamp), a.order_date) AS user_days_since_registration
    , case when customer_registration_initiation_timestamp is null then 'unknown'
            when year(customer_registration_initiation_timestamp) <= 2022 then '2022 and before'
            else cast(year(customer_registration_initiation_timestamp) as varchar) end as user_registration_year
    , DATE_DIFF('day', DATE(cohort_timestamp), a.order_date) AS user_days_since_first_purchase
    , DATE_DIFF('day', DATE(customer_activation_timestamp), a.order_date) AS user_days_since_activation
    , acc.customer_activation_timestamp
    , acc.customer_marketing_channel
    , acc.is_activated_account
    , acc.cohort_timestamp
    , coalesce(case when segm.customer_segment  in ('SUPER_F', 'Super F') then 'Super F' else segm.customer_segment end,  'undefined') as customer_segment
    , COALESCE(
            CASE WHEN vip.status_group IS NULL THEN 'na'
                 WHEN vip.status_group != 'nostatus' THEN vip.status_group
                 ELSE 'na' END, 
            'na') AS user_club
    , acc.is_newsletter_daily 
    , acc.is_newsletter_weekly 
    , acc.is_newsletter_special 
    , case when inv.inviter_hyb_customer_id is not null then true else false end as is_inviter
    , case
            when seg.customer_ranking_percentile >= 0.97 then 0
            when seg.customer_segment in ('F', 'SUPER_F', 'Super F') then 1
            when seg.customer_ranking_percentile >0 then 2
            else null end as customer_access_tier
    , coalesce(ltm.customer_type, 'no customer') as customer_type
FROM backend_nmv a
    LEFT JOIN dat_core_accounts acc ON a.hyb_customer_id = acc.hyb_customer_id
    LEFT JOIN {{ ref('dim_customer_segment') }} segm ON acc.hyb_customer_id = segm.hyb_customer_id
    AND a.order_date >= DATE(dbt_valid_from) AND a.order_date < DATE(dbt_valid_to)
    LEFT JOIN cust_data vip ON a.hyb_customer_id = vip.webshop_customer_id 
    AND a.order_date = vip.report_date
    left join inviter_flag inv on acc.hyb_customer_id = inv.inviter_hyb_customer_id
    and a.order_date >= inv.first_invitee_date
    left join {{ source('dat_demand_mrt', 'fct_customer_segmentation_snapshot') }} seg
    on acc.hyb_customer_id = seg.hyb_customer_id
    and a.order_date >= date(seg.dbt_valid_from) and a.order_date < date(coalesce(seg.dbt_valid_to, date'9999-12-31'))  
    left join {{ ref('dt_ltm_customer_flag') }} ltm
    on acc.hyb_customer_id = ltm.hyb_customer_id
    and a.order_date = ltm.report_date
)
select *
    , 'total' as application_environment
    , case 
    when user_days_since_registration is null then 'n/a'
    when user_days_since_registration <= 7   then '0-7'
    when user_days_since_registration <= 30  then '8-30'
    when user_days_since_registration <= 180 then '31-180'
    when user_days_since_registration > 180  then '>180'
    end 
as user_days_since_registration_group
,case 
    when user_days_since_first_purchase is null then 'n/a'
    when user_days_since_first_purchase <= 7   then '0-7'
    when user_days_since_first_purchase <= 30  then '8-30'
    when user_days_since_first_purchase <= 180 then '31-180'
    when user_days_since_first_purchase > 180  then '>180'
    end 
as user_days_since_first_purchase_group

,case 
    when user_days_since_activation is null then 'n/a'
    when user_days_since_activation <= 7   then '0-7'
    when user_days_since_activation <= 30  then '8-30'
    when user_days_since_activation <= 180 then '31-180'
    when user_days_since_activation > 180  then '>180'
    end 
as user_days_since_activation_group
-- Flags, so that we can define onsite segments (in power bi ) 
, false as with_productclick
, false as with_productview
, false as with_3_or_more_productview

, false as with_a2c
, false as with_a2w
, false as with_view_cart
, false as with_transaction
, false as with_checkout_shipping
, false as with_checkout_summary
, false as is_bouncer
from final_base