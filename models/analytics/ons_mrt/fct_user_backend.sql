
{{
    config(
      materialized='incremental',
      unique_key='report_date',
      properties={"partitioning": "ARRAY['report_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level4"],
	    on_schema_change='append_new_columns',
    )
}}



-- set script variables
    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}
    -- start and end dates
{% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}




WITH 
logins AS (
    SELECT 
        hyb_customer_id
        , login_date as report_date
        , COUNT(*) AS logins
    FROM {{ source('dat_core', 'fct_customer_login') }}
    WHERE 
        login_date between date( {{ start_date }} ) and date( {{ end_date }} )
    GROUP BY 1, 2
),
logins_user AS (
    SELECT 
        hyb_customer_id
        , report_date
        , EXTRACT(YEAR FROM report_date) AS login_year
        , EXTRACT(MONTH FROM report_date) AS login_month
        , EXTRACT(WEEK FROM report_date) AS login_week
        , EXTRACT(QUARTER FROM report_date) AS login_quarter
        , DATE_TRUNC('week', report_date) AS login_weektrunc
        , DATE_TRUNC('week', LEAD(report_date) OVER (PARTITION BY hyb_customer_id ORDER BY report_date)) AS next_login_weektrunc
        , logins
    FROM logins
),
logins_user_rk AS (
    SELECT 
        a.*
        , ROW_NUMBER() OVER (PARTITION BY hyb_customer_id, login_year ORDER BY report_date) AS rk_year
        , ROW_NUMBER() OVER (PARTITION BY hyb_customer_id, login_year, login_month ORDER BY report_date) AS rk_month
        , ROW_NUMBER() OVER (PARTITION BY hyb_customer_id, login_year, login_week ORDER BY report_date) AS rk_week
        , ROW_NUMBER() OVER (PARTITION BY hyb_customer_id, login_year, login_week ORDER BY report_date DESC) AS rk_week_desc
        , ROW_NUMBER() OVER (PARTITION BY hyb_customer_id, login_year, login_quarter ORDER BY report_date) AS rk_quarter
        , DATE_DIFF('week', login_weektrunc, next_login_weektrunc) AS fullweek_to_nextlogin
    FROM logins_user a
),
dat_core_accounts AS (
    SELECT 
        a.customer_id
        , a.ga_customer_id
        , a.hyb_customer_id
        , a.customer_country_code
        , customer_registration_initiation_timestamp
        , customer_activation_timestamp
        , CASE 
            WHEN customer_subchannel_mapped = 'viral' THEN 'viral'
            WHEN customer_subchannel_mapped IN ('influencer', 'podcast') THEN 'influencer'
            WHEN customer_subchannel_mapped IN ('facebook', 'instagram', 'snapchat', 'tiktok', 'pinterest') THEN 'paid_social'
            WHEN customer_subchannel_mapped IN ('affiliate', 'newsletter', 'print', 'parcelinserts') THEN 'partnership'
            ELSE 'other'
          END AS customer_marketing_channel
        , is_activated_account
        , b.cohort_timestamp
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
cust_data AS (
    SELECT 
        a.*
    FROM {{ source('dmd_marketing_mrt', 'fct_vip_status_history') }} a
    WHERE report_date between date( {{ start_date }} ) and date( {{ end_date }} )
),
backend_logins AS (
    SELECT 
        a.*
        , acc.customer_country_code
        , acc.customer_registration_initiation_timestamp
        , DATE_DIFF('day', DATE(customer_registration_initiation_timestamp), a.report_date) AS user_days_since_registration
        , DATE_DIFF('day', DATE(cohort_timestamp), a.report_date) AS user_days_since_first_purchase
        , DATE_DIFF('day', DATE(customer_activation_timestamp), a.report_date) AS user_days_since_activation
        , acc.customer_activation_timestamp
        , acc.customer_marketing_channel
        , acc.is_activated_account
        , acc.cohort_timestamp
        , segm.customer_segment
        , COALESCE(
            CASE WHEN vip.status_group IS NULL THEN 'na'
                 WHEN vip.status_group != 'nostatus' THEN vip.status_group
                 ELSE 'na' END, 
            'na') AS user_club
    FROM logins_user_rk a
    LEFT JOIN dat_core_accounts acc ON a.hyb_customer_id = acc.hyb_customer_id
    LEFT JOIN {{ ref('dim_customer_segment') }} segm ON acc.hyb_customer_id = segm.hyb_customer_id
    AND a.report_date BETWEEN DATE(dbt_valid_from) AND DATE(dbt_valid_to)
    LEFT JOIN cust_data vip ON a.hyb_customer_id = vip.webshop_customer_id 
    AND a.report_date = vip.report_date
),
backend_nmv AS (
    SELECT 
        order_date
        , hyb_customer_id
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
)
SELECT 
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
    , a.*
    , amt_nmv_anticipated
    , amt_pc_2_reported_anticipated
    , amt_nmv_before_return
    , orders
    , qty_items_ordered
    , qty_items_sold
FROM backend_logins a
LEFT JOIN backend_nmv b
ON a.report_date = b.order_date
AND a.hyb_customer_id = b.hyb_customer_id