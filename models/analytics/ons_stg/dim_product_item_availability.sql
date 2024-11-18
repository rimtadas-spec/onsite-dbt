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
     , report_date
     , product_id
     , product_color_code
     , cast(size_availability_rate as double) as size_availability_rate
     , case when coalesce(size_availability_rate,0) < 0.01 then 'a) <1%' -- also include products with missing size availability
            when size_availability_rate >= 0.01 and size_availability_rate < 0.1 then 'b) 1% - 9%'
            when size_availability_rate >= 0.10 and size_availability_rate < 0.2 then 'c) 10% - 19%'
            when size_availability_rate >= 0.20 and size_availability_rate < 0.3 then 'd) 20% - 29%'
            when size_availability_rate >= 0.30 and size_availability_rate < 0.4 then 'e) 30% - 39%'
            when size_availability_rate >= 0.40 and size_availability_rate < 0.5 then 'f) 40% - 49%'
            when size_availability_rate >= 0.50 and size_availability_rate < 0.6 then 'g) 50% - 59%'
            when size_availability_rate >= 0.60 and size_availability_rate < 0.7 then 'h) 60% - 69%'
            when size_availability_rate >= 0.70 and size_availability_rate < 0.8 then 'i) 70% - 79%'
            when size_availability_rate >= 0.80 and size_availability_rate < 0.9 then 'j) 80% - 89%'
            when size_availability_rate >= 0.90 and size_availability_rate < 1 then 'k) >= 90%'
            when size_availability_rate = 1 then 'l) 100%'
            else 'z) n/a'
        end size_availability_rate_group
     , is_reporting_relevant
from {{ source('dat_core', 'fct_availability_rate') }}
where report_date >= date'2023-11-01'
