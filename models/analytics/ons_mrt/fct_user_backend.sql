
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
{% set start_date = var("start_dt_43") %}
{% set end_date = var("end_dt_1") %}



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
backend_logins AS (
    SELECT distinct
        a.*
        , acc.customer_country_code
        , acc.customer_registration_initiation_timestamp
        , DATE_DIFF('day', DATE(customer_registration_initiation_timestamp), a.report_date) AS user_days_since_registration
        , case when customer_registration_initiation_timestamp is null then 'unknown'
                when year(customer_registration_initiation_timestamp) <= 2022 then '2022 and before'
                else cast(year(customer_registration_initiation_timestamp) as varchar) end as user_registration_year
        , DATE_DIFF('day', DATE(cohort_timestamp), a.report_date) AS user_days_since_first_purchase
        , DATE_DIFF('day', DATE(customer_activation_timestamp), a.report_date) AS user_days_since_activation
        , acc.customer_activation_timestamp
        , acc.customer_marketing_channel
        , acc.is_activated_account
        , acc.cohort_timestamp
        , coalesce(case when segm.customer_segment in ('SUPER_F', 'Super F') then 'Super F' else segm.customer_segment end, 'undefined') as customer_segment
        , COALESCE(
            CASE WHEN vip.status_group IS NULL THEN 'na'
                 WHEN vip.status_group != 'nostatus' THEN vip.status_group
                 ELSE 'na' END, 
            'na') AS user_club
        , is_newsletter_daily 
        , is_newsletter_weekly 
        , is_newsletter_special 
        , case when inv.inviter_hyb_customer_id is not null then true else false end as is_inviter
        , case
            when seg.customer_ranking_percentile >= 0.97 then 0
            when seg.customer_segment in ('F', 'SUPER_F', 'Super F') then 1
            when seg.customer_ranking_percentile >0 then 2
            else null
        end as customer_access_tier
        , coalesce(ltm.customer_type, 'no customer') as customer_type
    FROM logins_user_rk a
    LEFT JOIN dat_core_accounts acc ON a.hyb_customer_id = acc.hyb_customer_id
    LEFT JOIN {{ ref('dim_customer_segment') }} segm ON acc.hyb_customer_id = segm.hyb_customer_id
    AND a.report_date >= DATE(dbt_valid_from) AND a.report_date < DATE(dbt_valid_to)
    LEFT JOIN cust_data vip ON a.hyb_customer_id = vip.webshop_customer_id 
    AND a.report_date = vip.report_date
    left join inviter_flag inv on acc.hyb_customer_id = inv.inviter_hyb_customer_id
    and a.report_date >= inv.first_invitee_date
    left join {{ source('dat_demand_mrt', 'fct_customer_segmentation_snapshot') }} seg
    on acc.hyb_customer_id = seg.hyb_customer_id
    and a.report_date >= date(seg.dbt_valid_from) and a.report_date < date(coalesce(seg.dbt_valid_to, date'9999-12-31'))
    left join {{ ref('dt_ltm_customer_flag') }} ltm
    on acc.hyb_customer_id = ltm.hyb_customer_id
    and a.report_date = ltm.report_date    
)
SELECT distinct
cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
    , a.*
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
, false as with_app
, false as with_web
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

FROM backend_logins a