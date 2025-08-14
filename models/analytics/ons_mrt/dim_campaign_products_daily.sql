{{
    config(
      materialized='table',
      properties={"partitioning": "ARRAY['report_date']"},
      unique_key=['report_date','campaign_id','product_id'],
      tags=["starburst","level0","once","many"],
    )
}}



with dates as (
select distinct
       campaign_start_date as report_date 
from {{ source('dat_core', 'dim_campaign_product') }}
where campaign_start_date >= date'2022-01-01'
)

, base as (
select *
        -- only one productt id per date, in case of more campaigns, the one with lowest number is kept
       , row_number() over (partition by  report_date, product_id order by tracking_campaign_id desc) as rk
from (
      select distinct
             cast(b.report_date as date) as report_date
           , cast(a.campaign_start_date as date) as campaign_start_date
           , cast(a.campaign_end_date as date) as campaign_end_date
           , a.campaign_id
           , a.product_id
           , cast(a.tracking_campaign_id as bigint) as tracking_campaign_id
           , '' as campaign_type -- a placeholder until they adjust the source table
           , a.campaign_working_title
           , a.campaign_working_title like '%(sale)%' as campaign_is_sale
           , a.campaign_working_title like '%(new)%' as campaign_is_new
           , a.campaign_working_title like '%(inspo)%' as campaign_is_inspo
           , a.campaign_working_title like 'bb%' as campaign_is_blockbuster
           , concat(cast(b.report_date as varchar), a.product_id) as product_event_date_key
           
      from {{ source('dat_core', 'dim_campaign_product_item') }} a
      left join 
           dates b 
      on b.report_date between a.campaign_start_date and a.campaign_end_date
      where a.campaign_start_date >= date'2022-01-01'
     )
)

select * 
from base
where rk = 1