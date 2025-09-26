{{
    config(
      materialized='incremental',
      unique_key='event_date',
      incremental_strategy='delete+insert',
	  partition_by={'field': 'event_date','data_type': 'date'},
      tags=["starburst","level1","bq1","many"],
	  on_schema_change='append_new_columns',
    )
}}

with cust_data as (
select a.*, ga_customer_id 
from {{ source('dat_core', 'dim_customer_vip_status_hist') }} a
inner join
iceberg.dat_core.dim_customer b
on a.customer_id = b.customer_id)


, aggr_level as (
--item list index group level (containing both impression & list group level metrics for 1-100)
    SELECT 
        a.event_date, 
        item_list_name,
        item_list_grp,
        case 
            when item_list_index between 0 and 20 then '1) 1 to 20'
            when item_list_index between 21 and 50 then '2) 21 to 50'
            when item_list_index between 51 and 75 then '3) 51 to 75'
            when item_list_index between 76 and 100 then '4) 76 to 100'
            else 'NA' 
        end as item_list_index_grp,
        is_luxury, 
        application_country,
        applicationEnvironment, 
        device_category,
        MIN(
            case when event_date<date'2025-09-23' then
                REPLACE(user_club, 'basic', '00')
            else
            case when lower(b.vip_status) is null then 'NA'
			when lower(b.vip_status) !='nostatus' then b.vip_status
			else 'NA'
            end
        end ) AS user_club,
        COUNT(DISTINCT session_id) AS unique_list_views,
        COUNT(DISTINCT CASE WHEN first_click_timestamp IS NOT NULL 
                            AND first_click_timestamp > first_impression_timestamp 
                            THEN session_id end) AS unique_list_productclicks,
        COUNT(DISTINCT CASE WHEN first_a2c_timestamp IS NOT NULL 
                            AND first_a2c_timestamp > first_impression_timestamp 
                            THEN session_id END) AS unique_list_addtocarts,
        COUNT(DISTINCT CASE WHEN first_a2w_timestamp IS NOT NULL 
                            AND first_a2w_timestamp > first_impression_timestamp 
                            THEN session_id END) AS unique_list_addtowishlists,
        COUNT(DISTINCT CASE WHEN first_transaction_timestmap IS NOT NULL 
                            AND first_transaction_timestmap > first_impression_timestamp 
                            THEN session_id END) AS unique_list_transactions,
        COUNT(DISTINCT concat(session_id, item_list_name, cast( item_list_index as varchar), item_id)) AS unique_product_impressions,
        COUNT(DISTINCT CASE WHEN first_click_timestamp IS NOT NULL 
                            AND first_click_timestamp > first_impression_timestamp 
                            THEN concat(session_id, item_list_name, cast( item_list_index as varchar), item_id)  end) AS unique_product_impression_productclicks,
        COUNT(DISTINCT CASE WHEN first_a2c_timestamp IS NOT NULL 
                            AND first_a2c_timestamp > first_impression_timestamp 
                            THEN concat(session_id, item_list_name, cast( item_list_index as varchar), item_id) END) AS unique_product_impression_addtocarts,
        COUNT(DISTINCT CASE WHEN first_a2w_timestamp IS NOT NULL 
                            AND first_a2w_timestamp > first_impression_timestamp 
                            THEN concat(session_id, item_list_name, cast( item_list_index as varchar), item_id) END) AS unique_product_impression_addtowishlists,
        COUNT(DISTINCT CASE WHEN first_transaction_timestmap IS NOT NULL 
                            AND first_transaction_timestmap > first_impression_timestamp 
                            THEN concat(session_id, item_list_name,cast( item_list_index as varchar), item_id) END) AS unique_product_impression_transactions
    FROM 
       {{ source('ga4_staging', 'productlist_position_metrics_raw') }} a 
       left join cust_data b
       on a.user_id = b.ga_customer_id
       and a.event_date between date(b.valid_from) and date(coalesce(b.valid_to, date'9999-12-31'))
       where item_list_grp in ('campaigns','category','designers','search results')
       and item_list_index between 0 and 100
       -- Conditional for incremental or full refresh
       {% if is_incremental() %}
           and a.event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and a.event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
       {% endif %}
    GROUP BY 
        1, 2, 3, 4, 5, 6, 7, 8

    UNION ALL

    SELECT 
        a.event_date, 
        item_list_name,
        item_list_grp,
        '0) TOTAL' as item_list_index_grp,
        is_luxury, 
        application_country,
        applicationEnvironment, 
        device_category,
        MIN(
            case when event_date<date'2025-09-23' then
                REPLACE(user_club, 'basic', '00')
            else
            case when lower(b.vip_status) is null then 'NA'
			when lower(b.vip_status) !='nostatus' then b.vip_status
			else 'NA'
            end
        end ) AS user_club,
        COUNT(DISTINCT session_id) AS unique_list_views,
        COUNT(DISTINCT CASE WHEN first_click_timestamp IS NOT NULL 
                            AND first_click_timestamp > first_impression_timestamp 
                            THEN session_id end) AS unique_list_productclicks,
        COUNT(DISTINCT CASE WHEN first_a2c_timestamp IS NOT NULL 
                            AND first_a2c_timestamp > first_impression_timestamp 
                            THEN session_id END) AS unique_list_addtocarts,
        COUNT(DISTINCT CASE WHEN first_a2w_timestamp IS NOT NULL 
                            AND first_a2w_timestamp > first_impression_timestamp 
                            THEN session_id END) AS unique_list_addtowishlists,
        COUNT(DISTINCT CASE WHEN first_transaction_timestmap IS NOT NULL 
                            AND first_transaction_timestmap > first_impression_timestamp 
                            THEN session_id END) AS unique_list_transactions,
        COUNT(DISTINCT concat(session_id, item_list_name, cast( item_list_index as varchar), item_id)) AS unique_product_impressions,
        COUNT(DISTINCT CASE WHEN first_click_timestamp IS NOT NULL 
                            AND first_click_timestamp > first_impression_timestamp 
                            THEN concat(session_id, item_list_name, cast( item_list_index as varchar), item_id)  end) AS unique_product_impression_productclicks,
        COUNT(DISTINCT CASE WHEN first_a2c_timestamp IS NOT NULL 
                            AND first_a2c_timestamp > first_impression_timestamp 
                            THEN concat(session_id, item_list_name, cast( item_list_index as varchar), item_id) END) AS unique_product_impression_addtocarts,
        COUNT(DISTINCT CASE WHEN first_a2w_timestamp IS NOT NULL 
                            AND first_a2w_timestamp > first_impression_timestamp 
                            THEN concat(session_id, item_list_name, cast( item_list_index as varchar), item_id) END) AS unique_product_impression_addtowishlists,
        COUNT(DISTINCT CASE WHEN first_transaction_timestmap IS NOT NULL 
                            AND first_transaction_timestmap > first_impression_timestamp 
                            THEN concat(session_id, item_list_name,cast( item_list_index as varchar), item_id) END) AS unique_product_impression_transactions
    FROM 
       {{ source('ga4_staging', 'productlist_position_metrics_raw') }} a 
       left join cust_data b
       on a.user_id = b.ga_customer_id
       and a.event_date between date(b.valid_from) and date(coalesce(b.valid_to, date'9999-12-31')) 
       where item_list_grp in ('campaigns','category','designers','search results')
       -- Conditional for incremental or full refresh
       {% if is_incremental() %}
           and event_date BETWEEN {{var("start_dt_2")}} AND {{var("end_dt_1")}}
       {% else %}
           and event_date BETWEEN DATE('2024-09-01') AND {{var("end_dt_1")}}
       {% endif %}
    GROUP BY 
        1, 2, 3, 4, 5, 6, 7, 8
)

select 
    event_date, 
    item_list_name,
    item_list_grp,
    item_list_index_grp,
    coalesce(is_luxury,'false') = 'true' as is_luxury, 
    application_country,
    applicationEnvironment, 
    device_category,
    user_club,
    cast(unique_list_views as double) as unique_list_views,
    cast(unique_list_productclicks as double) as unique_list_productclicks,
    cast(unique_list_addtocarts as double) as unique_list_addtocarts,
    cast(unique_list_addtowishlists as double) as unique_list_addtowishlists,
    cast(unique_list_transactions as double) as unique_list_transactions,
    cast(unique_product_impressions as double) as unique_product_impressions,
    cast(unique_product_impression_productclicks as double) as unique_product_impression_productclicks,
    cast(unique_product_impression_addtocarts as double) as unique_product_impression_addtocarts,
    cast(unique_product_impression_addtowishlists as double) as unique_product_impression_addtowishlists,
    cast(unique_product_impression_transactions as double) as unique_product_impression_transactions,
    cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
from aggr_level