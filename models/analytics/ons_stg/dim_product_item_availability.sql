{{
    config(
      materialized='table',
      unique_key='report_date',
      properties={"partitioning": "ARRAY['report_date']"},
      tags=["starburst","level1"],
    )
}}


select 'starburst' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , a.report_date
     , a.product_id
     , a.product_color_code as sap_style_id_with_cv_fallback
     , b.product_color_code
     , cast(a.size_availability_rate as double) as size_availability_rate
     , a.is_reporting_relevant
from {{ source('dat_core', 'fct_availability_rate') }} a
left join
     {{ source('dat_core', 'dim_product_item') }} b
on a.product_id = b.product_id
and (a.product_color_code = b.product_color_code or a.product_color_code = b.sap_style_id_with_cv_fallback)
where a.report_date >= date'2023-11-01'
