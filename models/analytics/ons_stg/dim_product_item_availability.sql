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
     , case when coalesce(a.size_availability_rate,0) < 0.01 then 'a) <1%' -- also include products with missing size availability
            when a.size_availability_rate >= 0.01 and a.size_availability_rate < 0.1 then 'b) 1% - 9%'
            when a.size_availability_rate >= 0.10 and a.size_availability_rate < 0.2 then 'c) 10% - 19%'
            when a.size_availability_rate >= 0.20 and a.size_availability_rate < 0.3 then 'd) 20% - 29%'
            when a.size_availability_rate >= 0.30 and a.size_availability_rate < 0.4 then 'e) 30% - 39%'
            when a.size_availability_rate >= 0.40 and a.size_availability_rate < 0.5 then 'f) 40% - 49%'
            when a.size_availability_rate >= 0.50 and a.size_availability_rate < 0.6 then 'g) 50% - 59%'
            when a.size_availability_rate >= 0.60 and a.size_availability_rate < 0.7 then 'h) 60% - 69%'
            when a.size_availability_rate >= 0.70 and a.size_availability_rate < 0.8 then 'i) 70% - 79%'
            when a.size_availability_rate >= 0.80 and a.size_availability_rate < 0.9 then 'j) 80% - 89%'
            when a.size_availability_rate >= 0.90 and a.size_availability_rate < 1 then 'k) >= 90%'
            when a.size_availability_rate = 1 then 'l) 100%'
            else 'z) n/a'
        end size_availability_rate_group
     , a.is_reporting_relevant
from {{ source('dat_core', 'fct_availability_rate') }} a
left join
     {{ source('dat_core', 'dim_product_item') }} b
on a.product_id = b.product_id
and (a.product_color_code = b.product_color_code or a.product_color_code = b.sap_style_id_with_cv_fallback)
where a.report_date >= date'2023-11-01'
