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


-- set date variables

    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}

    -- start date - taking into account if the table runs for the first time or incrementaly
{% if is_incremental() %}
    {% set start_date = "date_add('day', " ~ -43 ~ ", date(" ~ run_date ~ ") )" %}
{% else %}
    {% set start_date = "'2022-01-01'" %}
{% endif %}

    -- end date
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}



with filtered_rows as (
select 
  distinct 
    cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc,
    cast(tracking_campaign_id as integer) as tracking_campaign_id,
    campaign_title,
    cast(campaign_start_date as date) as campaign_start_date,
    cast(campaign_end_date as date) as campaign_end_date,
    campaign_working_title,
    campaign_working_title like '%(sale)%' as campaign_is_sale,
    campaign_working_title like '%(new)%' as campaign_is_new,
    campaign_working_title like '%(inspo)%' as campaign_is_inspo,
    campaign_working_title like 'bb%' as campaign_is_blockbuster,
    is_boutique,
    campaign_topic,
    campaign_gender,
    campaign_format,
    home_feed_section,
    row_number() over (partition by tracking_campaign_id order by campaign_Start_date asc) as rk
from {{ source('dat_core', 'dim_campaign_product_item') }}
where cast(campaign_start_date as date) between date( {{ start_date }} ) and date( {{ end_date }} )
)

select * 
from filtered_rows
where rk = 1