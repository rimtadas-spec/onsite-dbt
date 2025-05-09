{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
	    on_schema_change='append_new_columns',
      tags=["starburst","level2","once","many"],
    )
}}



with top_20_positions as (
    select distinct
          event_date
        , session_id
        , item_list_name
        , is_luxury
        , item_id
    from {{ ref('ga_events_view_item_list_index') }}
    where 
    -- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-16') and {{var("end_dt_1")}}
{% endif %}
    and item_list_index<=20
)
, selling_price as (
    SELECT 
         concat_ws('__', items.product_id, items.sap_style_id_with_cv_fallback) as item_id
       , approx_percentile(amt_item_price, 0.5) as med_sales_price
    FROM {{ source('dat_core', 'dim_product_item') }} as items
    INNER JOIN {{ source('dat_core', 'fct_item_sales_price_history') }}  as price
		ON items.product_variant_id = price.product_variant_id
	GROUP BY 1

)
select 
      max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
    , a.event_date
    , a.session_id
    , sum(med_sales_price) as total_sales_price
    , count(distinct concat(item_list_name, cast(is_luxury as varchar), a.item_id )) as unique_list_itemid_impessions_top20
from top_20_positions a
inner join selling_price b
on a.item_id = b.item_id
group by 2,3