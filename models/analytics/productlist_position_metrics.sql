{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
      tags=["starburst","growthbook", "level4"],
	  on_schema_change='append_new_columns',
	  pre_hook=["set role role_onsite"],
	  full_refresh=false
    )
}}

SELECT 
        a.event_date, 
        item_list_name,
        item_list_grp,
         case when item_list_index between 0 and 20 then '1) 1 to 20'
            when item_list_index between 21 and 50 then '2) 21 to 50'
            when item_list_index between 51 and 100 then '3) 51 to 100'
            else 'NA' end as item_list_index_grp,
        is_luxury, 
        application_country,
        applicationEnvironment, 
        device_category,
        MIN(REPLACE(user_club, 'basic', '00')) AS user_club,
        COUNT(DISTINCT session_id) AS unique_list_impressions,
        COUNT(DISTINCT CASE WHEN first_click_timestamp IS NOT NULL AND first_click_timestamp > first_impression_timestamp THEN session_id end) AS unique_productclicks,
        COUNT(DISTINCT CASE WHEN first_a2c_timestamp IS NOT NULL AND first_a2c_timestamp > first_impression_timestamp THEN session_id END) AS unique_addtocarts,
        COUNT(DISTINCT CASE WHEN first_a2w_timestamp IS NOT NULL AND first_a2w_timestamp > first_impression_timestamp THEN session_id END) AS unique_addtowishlists,
        COUNT(DISTINCT CASE WHEN first_transaction_timestmap IS NOT NULL AND first_transaction_timestmap > first_impression_timestamp THEN session_id END) AS unique_transactions
    FROM 
    {{ source('ga4_staging', 'productlist_position_metrics_raw') }} a 
       where item_list_grp in ('campaigns','category','designers','search results')
       and item_list_index between 0 and 100
        AND 
        (
            {% if is_incremental() %}
                event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
            {% else %}
                event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
            {% endif %}
        )
    GROUP BY 
        1, 2, 3, 4, 5, 6, 7, 8

    UNION ALL 
    
      SELECT 
        a.event_date, 
        item_list_name,
        case -- undefined lists
             when item_list_name is null or trim(item_list_name) in('','(not set)') then 'undefined'
             -- known PLPs
             when lower(split_part(item_list_name,'/',2)) in ('campaigns','designers','search results','no search results') then lower(split_part(item_list_name,'/', 2))
             -- category PLPs
             when lower(coalesce(split_part(item_list_name,'/', 2), split_part(item_list_name,'/',1))) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') then 'category'
             -- you might also like
             when regexp_like(item_list_name,'(?i)you might also like') then 'you might also like'
             -- your recently viewed items
             when regexp_like(item_list_name,'(?i)your recently viewed items|last viewed products|lvp') then 'your recently viewed items'
             -- similar product & matching products
             when lower(item_list_name) in ('similar products','matching products') then lower(item_list_name)
             -- favourite desinger
             when regexp_like(item_list_name,'(?i)favourite designer') then 'favourite designer'
             -- standard desinger
             when regexp_like(item_list_name,'(?i)standard designer') then 'standard designer'
             -- wishlist
             when lower(item_list_name) ='wishlist' then lower(item_list_name)
             -- top seller & topseller
             when regexp_like(item_list_name,'(?i)top seller|topseller') then 'topseller'
             -- other lists like sliders
             else 'other'
       end as  item_list_grp,
        '0) TOTAL' as item_list_index_grp,
        is_luxury, 
        applicationCountry as application_country,
        app_env as applicationEnvironment,
        device_category,
        MIN(REPLACE(userclub, 'basic', '00')) AS user_club,
        SUM(sessions_view) AS unique_list_impressions,
        SUM(sessions_productclick) AS unique_productclicks,
        SUM(sessions_a2c) AS unique_addtocarts,
        SUM(sessions_a2w) AS unique_addtowishlists,
        SUM(sessions_transaction) AS unique_transactions
    FROM 
    {{ source('ga4_reporting', 'productlist_metrics') }} a 
       where ( item_list_name is null or trim(item_list_name) in('','(not set)') or
             lower(split_part(item_list_name,'/',2)) in ('campaigns','designers','search results','no search results') or
            lower(coalesce(split_part(item_list_name,'/', 2), split_part(item_list_name,'/',1))) in ('clothing','accessories','shoes','sports','women','men','kids','babies','girls','boys') )

        AND 
        (
            {% if is_incremental() %}
                event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
            {% else %}
                event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
            {% endif %}
        )
    GROUP BY 
        1, 2, 3, 4, 5, 6, 7, 8;