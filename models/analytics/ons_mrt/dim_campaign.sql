{{
    config(
      materialized='incremental',
      unique_key='tracking_campaign_id',
      properties={"partitioning": "ARRAY['campaign_start_date']"},
      incremental_strategy='delete+insert',
      tags=["starburst","level0","once","many"],
	  on_schema_change='append_new_columns',
    )
}}

with filtered_rows as (
select 
  distinct 
    cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
    a.tracking_campaign_id,
    a.campaign_title,
    cast(a.campaign_start_date as date) as campaign_start_date,
    cast(campaign_end_date as date) as campaign_end_date,
    campaign_working_title,
    a.campaign_working_title like '%(sale)%' as campaign_is_sale,
    a.campaign_working_title like '%(new)%' as campaign_is_new,
    a.campaign_working_title like '%(inspo)%' as campaign_is_inspo,
    a.campaign_working_title like 'bb%' as campaign_is_blockbuster,
    a.is_boutique,
    a.campaign_topic,
    a.campaign_gender,
    a.campaign_format,
    a.home_feed_section,
    row_number() over (partition by a.tracking_campaign_id order by a.campaign_Start_date asc) as rk
from {{ source('dat_core', 'dim_campaign_product_item') }} a
where 
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    cast(a.campaign_start_date as date) between {{var("start_dt_43")}} and {{var("end_dt_1")}}
{% else %}
    cast(a.campaign_start_date as date) between date('2022-01-01') and {{var("end_dt_1")}}
{% endif %}
)
select * from filtered_rows
where rk =1