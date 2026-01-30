{{
    config(
      unique_key='_timestamp',
      properties={"partitioning": "ARRAY['_timestamp']"},
      tags=["starburst","level7","many"],
    )
}}


-- set script variables
{% set start_date = var("start_dt_43") %}
{% set end_date = var("end_dt_1") %}


WITH extrapolation AS (
    SELECT 
        order_date
        , customer_country_code
        , CAST(SUM(CASE WHEN with_attribution_touch THEN amt_nmv_anticipated_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(amt_nmv_anticipated_attributed_first_touch) AS DOUBLE) AS share_amt_nmv_anticipated_attributed_tracked
        , CAST(SUM(CASE WHEN with_attribution_touch THEN amt_nmv_before_return_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(amt_nmv_before_return_attributed_first_touch) AS DOUBLE) AS share_amt_nmv_before_return_attributed_tracked
        , CAST(SUM(CASE WHEN with_attribution_touch THEN amt_pc_2_reported_anticipated_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(amt_pc_2_reported_anticipated_attributed_first_touch) AS DOUBLE) AS share_amt_pc_2_reported_anticipated_attributed_tracked
        , CAST(SUM(CASE WHEN with_attribution_touch THEN qty_items_sold_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(qty_items_sold_attributed_first_touch) AS DOUBLE) AS share_qty_items_sold_attributed_tracked
        , CAST(SUM(CASE WHEN with_attribution_touch THEN qty_items_sold_anticipated_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(qty_items_sold_anticipated_attributed_first_touch) AS DOUBLE) AS share_qty_items_sold_anticipated_attributed_tracked
        , CAST(SUM(CASE WHEN with_attribution_touch THEN amt_discount_plus_voucher_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(amt_discount_plus_voucher_attributed_first_touch) AS DOUBLE) AS share_amt_discount_plus_voucher_attributed_tracked
        , CAST(SUM(CASE WHEN with_attribution_touch THEN amt_nmv_at_rrp_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(amt_nmv_at_rrp_attributed_first_touch) AS DOUBLE) AS share_amt_nmv_at_rrp_attributed_tracked
        , CAST(SUM(CASE WHEN with_attribution_touch THEN amt_nmv_after_discount_attributed_first_touch END) AS DOUBLE) / 
          CAST(SUM(amt_nmv_after_discount_attributed_first_touch) AS DOUBLE) AS share_amt_nmv_after_discount_attributed_tracked
    FROM {{ ref('fct_product_revenue_attribution') }}
    where order_date between date( {{ start_date }} ) and date( {{ end_date }} )
    GROUP BY 1, 2
), base AS (
    SELECT 
        * 
    FROM {{ ref('fct_product_revenue_attribution') }}
    where order_date between date( {{ start_date }} ) and date( {{ end_date }} )
), final_agg AS (
    SELECT 
        application_country_id AS customer_country_code_id
        , a.customer_country_code
        , CASE WHEN customer_gender LIKE 'male' OR customer_gender LIKE 'men' THEN 'men'
               WHEN customer_gender LIKE 'female' OR customer_gender LIKE 'women' THEN 'women'
               WHEN customer_gender LIKE 'kids' THEN 'kids'
               ELSE 'undefined' END AS customer_gender
        , CASE WHEN customer_gender LIKE 'male' OR customer_gender LIKE 'men' THEN 1
               WHEN customer_gender LIKE 'female' OR customer_gender LIKE 'women' THEN 2
               WHEN customer_gender LIKE 'kids' THEN 3
               ELSE 999 END AS customer_gender_id
        , customer_registration_channel
        , CASE WHEN REGEXP_LIKE(order_application_environment, '(?i)web') THEN 'web'
               WHEN REGEXP_LIKE(order_application_environment, '(?i)app_i') THEN 'app_ios'
               WHEN REGEXP_LIKE(order_application_environment, '(?i)app_android') THEN 'app_android'
               ELSE 'undefined' END AS order_application_environment 
        , CASE WHEN REGEXP_LIKE(order_application_environment, '(?i)web') THEN 1
               WHEN REGEXP_LIKE(order_application_environment, '(?i)app_i') THEN 2
               WHEN REGEXP_LIKE(order_application_environment, '(?i)app_android') THEN 3
               ELSE 999 END AS order_application_environment_id
        , a.order_device_category
        , e.device_category_id AS order_device_category_id
        , customer_vip_level
        , COALESCE(user_club_id, 8) AS customer_club_id
        , a.order_date
        , CAST(a.order_date AS TIMESTAMP) AS _timestamp
        , product_id
        , sap_style_id_with_cv_fallback AS product_color_code
        , a.event_date
        , item_id AS touch_item_id
        , item_list_index
        , item_list_is_luxury
        , search_source
        , item_list_name_1
        , item_list_name_2
        , item_list_name_3
        , item_list_name
        , creative_name
        , promotion_id
        , is_homefeed_element_click
        , homefeed_element
        , CASE WHEN REGEXP_LIKE(application_environment, '(?i)web') THEN 'web'
               WHEN REGEXP_LIKE(application_environment, '(?i)app_i') THEN 'app_ios'
               WHEN REGEXP_LIKE(application_environment, '(?i)app_android') THEN 'app_android'
               ELSE 'undefined' END AS event_application_environment 
        , CASE WHEN REGEXP_LIKE(application_environment, '(?i)web') THEN 1
               WHEN REGEXP_LIKE(application_environment, '(?i)app_i') THEN 2
               WHEN REGEXP_LIKE(application_environment, '(?i)app_android') THEN 3
               ELSE 999 END AS application_environment_id
        , a.device_category AS event_device_category
        , f.device_category_id
        , application_language
        , first_traffic_campaign
        , first_traffic_medium
        , first_traffic_source
        , item_list_grp AS item_list_type
        , days_before_transaction
        , with_attribution_touch
        , filter_group
        , attribution_level_1
        , attribution_grouped
        , CASE WHEN gender LIKE 'male' OR gender LIKE 'men' THEN 'men'
               WHEN gender LIKE 'female' OR gender LIKE 'women' THEN 'women'
               WHEN gender LIKE 'kids' THEN 'kids'
               ELSE 'undefined' END AS item_list_gender
        , CASE WHEN gender LIKE 'male' OR gender LIKE 'men' THEN 1
               WHEN gender LIKE 'female' OR gender LIKE 'women' THEN 2
               WHEN gender LIKE 'kids' THEN 3
               ELSE 999 END AS item_list_gender_id
        , category_level_1
        , category_level_2
        , category_level_3
        , category_levels
        , story_id
        , COALESCE(designer_id, 'undefined') AS designer_id
        , has_search_result
        , search_term
        , search_term_word_count
        , customer_segment
        , CONCAT(CAST(a.event_date AS varchar), product_id) AS product_event_date_key
        , SUM(amt_nmv_anticipated_attributed_first_touch) AS amt_nmv_anticipated_attributed_first_touch
        , SUM(amt_nmv_anticipated_attributed_last_touch) AS amt_nmv_anticipated_attributed_last_touch
        , SUM(amt_nmv_anticipated_attributed_first_touch_stories) AS amt_nmv_anticipated_attributed_first_touch_stories
        , SUM(amt_nmv_anticipated_attributed_u_shape) AS amt_nmv_anticipated_attributed_u_shape
        , SUM(amt_nmv_before_return_attributed_first_touch) AS amt_nmv_before_return_attributed_first_touch
        , SUM(amt_nmv_before_return_attributed_last_touch) AS amt_nmv_before_return_attributed_last_touch
        , SUM(amt_nmv_before_return_attributed_first_touch_stories) AS amt_nmv_before_return_attributed_first_touch_stories
        , SUM(amt_nmv_before_return_attributed_u_shape) AS amt_nmv_before_return_attributed_u_shape
        , SUM(amt_pc_2_reported_anticipated_attributed_first_touch) AS amt_pc_2_reported_anticipated_attributed_first_touch
        , SUM(amt_pc_2_reported_anticipated_attributed_last_touch) AS amt_pc_2_reported_anticipated_attributed_last_touch
        , SUM(amt_pc_2_reported_anticipated_attributed_first_touch_stories) AS amt_pc_2_reported_anticipated_attributed_first_touch_stories
        , SUM(amt_pc_2_reported_anticipated_attributed_u_shape) AS amt_pc_2_reported_anticipated_attributed_u_shape
        , SUM(amt_pc_2_operative_anticipated_attributed_first_touch) AS amt_pc_2_operative_anticipated_attributed_first_touch
        , SUM(amt_pc_2_operative_anticipated_attributed_last_touch) AS amt_pc_2_operative_anticipated_attributed_last_touch
        , SUM(amt_pc_2_operative_anticipated_attributed_first_touch_stories) AS amt_pc_2_operative_anticipated_attributed_first_touch_stories
        , SUM(amt_pc_2_operative_anticipated_attributed_u_shape) AS amt_pc_2_operative_anticipated_attributed_u_shape
        , SUM(qty_items_sold_attributed_first_touch) AS qty_items_sold_attributed_first_touch
        , SUM(qty_items_sold_attributed_last_touch) AS qty_items_sold_attributed_last_touch
        , SUM(qty_items_sold_attributed_first_touch_stories) AS qty_items_sold_attributed_first_touch_stories
        , SUM(qty_items_sold_attributed_u_shape) AS qty_items_sold_attributed_u_shape
        , SUM(qty_items_sold_anticipated_attributed_first_touch) AS qty_items_sold_anticipated_attributed_first_touch
        , SUM(qty_items_sold_anticipated_attributed_last_touch) AS qty_items_sold_anticipated_attributed_last_touch
        , SUM(qty_items_sold_anticipated_attributed_first_touch_stories) AS qty_items_sold_anticipated_attributed_first_touch_stories
        , SUM(qty_items_sold_anticipated_attributed_u_shape) AS qty_items_sold_anticipated_attributed_u_shape
        , SUM(amt_discount_plus_voucher_attributed_first_touch) AS amt_discount_plus_voucher_attributed_first_touch
        , SUM(amt_discount_plus_voucher_attributed_last_touch) AS amt_discount_plus_voucher_attributed_last_touch
        , SUM(amt_discount_plus_voucher_attributed_first_touch_stories) AS amt_discount_plus_voucher_attributed_first_touch_stories
        , SUM(amt_discount_plus_voucher_attributed_u_shape) AS amt_discount_plus_voucher_attributed_u_shape
        , SUM(amt_nmv_at_rrp_attributed_first_touch) AS amt_nmv_at_rrp_attributed_first_touch
        , SUM(amt_nmv_at_rrp_attributed_last_touch) AS amt_nmv_at_rrp_attributed_last_touch
        , SUM(amt_nmv_at_rrp_attributed_first_touch_stories) AS amt_nmv_at_rrp_attributed_first_touch_stories
        , SUM(amt_nmv_at_rrp_attributed_u_shape) AS amt_nmv_at_rrp_attributed_u_shape
        , SUM(amt_nmv_after_discount_attributed_first_touch) AS amt_nmv_after_discount_attributed_first_touch
        , SUM(amt_nmv_after_discount_attributed_last_touch) AS amt_nmv_after_discount_attributed_last_touch
        , SUM(amt_nmv_after_discount_attributed_first_touch_stories) AS amt_nmv_after_discount_attributed_first_touch_stories
        , SUM(amt_nmv_after_discount_attributed_u_shape) AS amt_nmv_after_discount_attributed_u_shape
    FROM base a
    LEFT JOIN {{ source('dat_demand_mrt', 'fct_customer_segmentation_snapshot') }} c
        ON a.hyb_customer_id = c.hyb_customer_id
        AND order_date >= DATE(dbt_valid_from) AND order_date < COALESCE(DATE(dbt_valid_to), DATE '2199-12-31')
    LEFT JOIN {{ ref('dim_onsite_user_club_id_pbi') }} d
        ON a.customer_club = d.customer_vip_level
    LEFT JOIN {{ ref('dim_onsite_device_category_id_pbi') }} e
        ON a.order_device_category = e.device_category
    LEFT JOIN  {{ ref('dim_onsite_device_category_id_pbi') }} f
        ON a.device_category = f.device_category
    LEFT JOIN {{ ref('dim_onsite_application_country_id_pbi') }} g
        ON a.customer_country_code = g.application_country
    GROUP BY 
        1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19, 
        20, 21, 22, 23, 24, 25, 26, 27, 28, 29, 30, 31, 32, 33, 34, 35, 36, 
        37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49, 50, 51, 52, 53, 54, 55
)
, order_product_relaized_discount_rate as (
  select order_date
        , product_id
        , 1 - COALESCE(SUM(AMT_NMV_AFTER_DISCOUNT) / NULLIF(SUM(AMT_NMV_AT_RRP), 0), 0) as realized_discount
        from {{ ref('fct_order_item') }}
        where order_date between date( {{ start_date }} ) and date( {{ end_date }} )
        and not is_cancelled 
        group by 1,2
)

SELECT 
    CAST(CURRENT_TIMESTAMP(6) AT TIME ZONE 'UTC' AS TIMESTAMP(6)) AS modified_at_timestamp_utc
    , a.*
    , case when b.realized_discount > 0 and b.realized_discount <= 0.4 then '1. 0-40%'
           when b.realized_discount > 0.4 and b.realized_discount <= 0.5 then '2. 41-50%'
           when b.realized_discount > 0.5 and b.realized_discount <= 0.6 then '3. 51-60%'
           when b.realized_discount > 0.6 and b.realized_discount <= 0.7 then '4. 61-70%'
           when b.realized_discount > 0.7 then '5. >70%'
           else '6. No Discount'
      end as realized_discount_rate_group
    , (CASE WHEN (amt_nmv_anticipated_attributed_first_touch) = 0 OR share_amt_nmv_anticipated_attributed_tracked = 0 
        THEN (amt_nmv_anticipated_attributed_first_touch) 
        ELSE (amt_nmv_anticipated_attributed_first_touch) / share_amt_nmv_anticipated_attributed_tracked END)
      AS amt_nmv_anticipated_attributed_first_touch_extrapolated

    , (CASE WHEN (amt_nmv_anticipated_attributed_last_touch) = 0 OR share_amt_nmv_anticipated_attributed_tracked = 0 
        THEN (amt_nmv_anticipated_attributed_last_touch) 
        ELSE (amt_nmv_anticipated_attributed_last_touch) / share_amt_nmv_anticipated_attributed_tracked END)
      AS amt_nmv_anticipated_attributed_last_touch_extrapolated

    , (CASE WHEN (amt_nmv_anticipated_attributed_first_touch_stories) = 0 OR share_amt_nmv_anticipated_attributed_tracked = 0 
        THEN (amt_nmv_anticipated_attributed_first_touch_stories) 
        ELSE (amt_nmv_anticipated_attributed_first_touch_stories) / share_amt_nmv_anticipated_attributed_tracked END)
      AS amt_nmv_anticipated_attributed_first_touch_stories_extrapolated

    , (CASE WHEN (amt_nmv_before_return_attributed_first_touch) = 0 OR share_amt_nmv_before_return_attributed_tracked = 0 
        THEN (amt_nmv_before_return_attributed_first_touch) 
        ELSE (amt_nmv_before_return_attributed_first_touch) / share_amt_nmv_before_return_attributed_tracked END)
      AS amt_nmv_before_return_attributed_first_touch_extrapolated

    , (CASE WHEN (amt_nmv_before_return_attributed_last_touch) = 0 OR share_amt_nmv_before_return_attributed_tracked = 0 
        THEN (amt_nmv_before_return_attributed_last_touch) 
        ELSE (amt_nmv_before_return_attributed_last_touch) / share_amt_nmv_before_return_attributed_tracked END)
      AS amt_nmv_before_return_attributed_last_touch_extrapolated

    , (CASE WHEN (amt_nmv_before_return_attributed_first_touch_stories) = 0 OR share_amt_nmv_before_return_attributed_tracked = 0 
        THEN (amt_nmv_before_return_attributed_first_touch_stories) 
        ELSE (amt_nmv_before_return_attributed_first_touch_stories) / share_amt_nmv_before_return_attributed_tracked END)
      AS amt_nmv_before_return_attributed_first_touch_stories_extrapolated

    , (CASE WHEN (amt_pc_2_reported_anticipated_attributed_first_touch) = 0 OR share_amt_pc_2_reported_anticipated_attributed_tracked = 0 
        THEN (amt_pc_2_reported_anticipated_attributed_first_touch) 
        ELSE (amt_pc_2_reported_anticipated_attributed_first_touch) / share_amt_pc_2_reported_anticipated_attributed_tracked END)
      AS amt_pc_2_reported_anticipated_attributed_first_touch_extrapolated

    , (CASE WHEN (amt_pc_2_reported_anticipated_attributed_last_touch) = 0 OR share_amt_pc_2_reported_anticipated_attributed_tracked = 0 
        THEN (amt_pc_2_reported_anticipated_attributed_last_touch) 
        ELSE (amt_pc_2_reported_anticipated_attributed_last_touch) / share_amt_pc_2_reported_anticipated_attributed_tracked END)
      AS amt_pc_2_reported_anticipated_attributed_last_touch_extrapolated

    , (CASE WHEN (amt_pc_2_reported_anticipated_attributed_first_touch_stories) = 0 OR share_amt_pc_2_reported_anticipated_attributed_tracked = 0 
        THEN (amt_pc_2_reported_anticipated_attributed_first_touch_stories) 
        ELSE (amt_pc_2_reported_anticipated_attributed_first_touch_stories) / share_amt_pc_2_reported_anticipated_attributed_tracked END)
      AS amt_pc_2_reported_anticipated_attributed_first_touch_stories_extrapolated

    , (CASE WHEN (qty_items_sold_attributed_first_touch) = 0 OR share_qty_items_sold_attributed_tracked = 0 
        THEN (qty_items_sold_attributed_first_touch) 
        ELSE (qty_items_sold_attributed_first_touch) / share_qty_items_sold_attributed_tracked END)
      AS qty_items_sold_attributed_first_touch_extrapolated

    , (CASE WHEN (qty_items_sold_attributed_last_touch) = 0 OR share_qty_items_sold_attributed_tracked = 0 
        THEN (qty_items_sold_attributed_last_touch) 
        ELSE (qty_items_sold_attributed_last_touch) / share_qty_items_sold_attributed_tracked END)
      AS qty_items_sold_attributed_last_touch_extrapolated

    , (CASE WHEN (qty_items_sold_attributed_first_touch_stories) = 0 OR share_qty_items_sold_attributed_tracked = 0 
        THEN (qty_items_sold_attributed_first_touch_stories) 
        ELSE (qty_items_sold_attributed_first_touch_stories) / share_qty_items_sold_attributed_tracked END)
      AS qty_items_sold_attributed_first_touch_stories_extrapolated

    , (CASE WHEN (qty_items_sold_anticipated_attributed_first_touch) = 0 OR share_qty_items_sold_anticipated_attributed_tracked = 0 
        THEN (qty_items_sold_anticipated_attributed_first_touch) 
        ELSE (qty_items_sold_anticipated_attributed_first_touch) / share_qty_items_sold_anticipated_attributed_tracked END)
      AS qty_items_sold_anticipated_attributed_first_touch_extrapolated

    , (CASE WHEN (qty_items_sold_anticipated_attributed_last_touch) = 0 OR share_qty_items_sold_anticipated_attributed_tracked = 0 
        THEN (qty_items_sold_anticipated_attributed_last_touch) 
        ELSE (qty_items_sold_anticipated_attributed_last_touch) / share_qty_items_sold_anticipated_attributed_tracked END)
      AS qty_items_sold_anticipated_attributed_last_touch_extrapolated

    , (CASE WHEN (qty_items_sold_anticipated_attributed_first_touch_stories) = 0 OR share_qty_items_sold_anticipated_attributed_tracked = 0 
        THEN (qty_items_sold_anticipated_attributed_first_touch_stories) 
        ELSE (qty_items_sold_anticipated_attributed_first_touch_stories) / share_qty_items_sold_anticipated_attributed_tracked END)
      AS qty_items_sold_anticipated_attributed_first_touch_stories_extrapolated

    , (CASE WHEN (amt_discount_plus_voucher_attributed_first_touch) = 0 OR share_amt_discount_plus_voucher_attributed_tracked = 0 
        THEN (amt_discount_plus_voucher_attributed_first_touch) 
        ELSE (amt_discount_plus_voucher_attributed_first_touch) / share_amt_discount_plus_voucher_attributed_tracked END)
      AS amt_discount_plus_voucher_attributed_first_touch_extrapolated

    , (CASE WHEN (amt_discount_plus_voucher_attributed_last_touch) = 0 OR share_amt_discount_plus_voucher_attributed_tracked = 0 
        THEN (amt_discount_plus_voucher_attributed_last_touch) 
        ELSE (amt_discount_plus_voucher_attributed_last_touch) / share_amt_discount_plus_voucher_attributed_tracked END)
      AS amt_discount_plus_voucher_attributed_last_touch_extrapolated

    , (CASE WHEN (amt_discount_plus_voucher_attributed_first_touch_stories) = 0 OR share_amt_discount_plus_voucher_attributed_tracked = 0 
        THEN (amt_discount_plus_voucher_attributed_first_touch_stories) 
        ELSE (amt_discount_plus_voucher_attributed_first_touch_stories) / share_amt_discount_plus_voucher_attributed_tracked END)
      AS amt_discount_plus_voucher_attributed_first_touch_stories_extrapolated

    , (CASE WHEN (amt_nmv_at_rrp_attributed_first_touch) = 0 OR share_amt_nmv_at_rrp_attributed_tracked = 0 
        THEN (amt_nmv_at_rrp_attributed_first_touch) 
        ELSE (amt_nmv_at_rrp_attributed_first_touch) / share_amt_nmv_at_rrp_attributed_tracked END)
      AS amt_nmv_at_rrp_attributed_first_touch_extrapolated

    , (CASE WHEN (amt_nmv_at_rrp_attributed_last_touch) = 0 OR share_amt_nmv_at_rrp_attributed_tracked = 0 
        THEN (amt_nmv_at_rrp_attributed_last_touch) 
        ELSE (amt_nmv_at_rrp_attributed_last_touch) / share_amt_nmv_at_rrp_attributed_tracked END)
      AS amt_nmv_at_rrp_attributed_last_touch_extrapolated

    , (CASE WHEN (amt_nmv_at_rrp_attributed_first_touch_stories) = 0 OR share_amt_nmv_at_rrp_attributed_tracked = 0 
        THEN (amt_nmv_at_rrp_attributed_first_touch_stories) 
        ELSE (amt_nmv_at_rrp_attributed_first_touch_stories) / share_amt_nmv_at_rrp_attributed_tracked END)
      AS amt_nmv_at_rrp_attributed_first_touch_stories_extrapolated

    , (CASE WHEN (amt_nmv_after_discount_attributed_first_touch) = 0 OR share_amt_nmv_after_discount_attributed_tracked = 0 
        THEN (amt_nmv_after_discount_attributed_first_touch) 
        ELSE (amt_nmv_after_discount_attributed_first_touch) / share_amt_nmv_after_discount_attributed_tracked END)
      AS amt_nmv_after_discount_attributed_first_touch_extrapolated

    , (CASE WHEN (amt_nmv_after_discount_attributed_last_touch) = 0 OR share_amt_nmv_after_discount_attributed_tracked = 0 
        THEN (amt_nmv_after_discount_attributed_last_touch) 
        ELSE (amt_nmv_after_discount_attributed_last_touch) / share_amt_nmv_after_discount_attributed_tracked END)
      AS amt_nmv_after_discount_attributed_last_touch_extrapolated

    , (CASE WHEN (amt_nmv_after_discount_attributed_first_touch_stories) = 0 OR share_amt_nmv_after_discount_attributed_tracked = 0 
        THEN (amt_nmv_after_discount_attributed_first_touch_stories) 
        ELSE (amt_nmv_after_discount_attributed_first_touch_stories) / share_amt_nmv_after_discount_attributed_tracked END)
      AS amt_nmv_after_discount_attributed_first_touch_stories_extrapolated
FROM final_agg a
LEFT JOIN extrapolation h
    ON a.order_date = h.order_date
    AND a.customer_country_code = h.customer_country_code
LEFT JOIN order_product_relaized_discount_rate b
    ON a.order_date = b.order_date
    AND a.product_id = b.product_id