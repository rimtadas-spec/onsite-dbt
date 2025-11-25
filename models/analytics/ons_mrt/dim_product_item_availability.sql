{{
    config(
      materialized='incremental',
      unique_key='report_date',
      properties={"partitioning": "ARRAY['report_date']"},
      tags=["starburst","level0","once","many"],
    )
}}


-- set script variables
{% set start_date = var("start_dt_2") %}
{% set end_date = var("end_dt_1") %}



with dim_product_item as (
select distinct
       product_id
     , product_color_code
     , sap_style_id_with_cv_fallback
     , product_color
from {{ source('dat_core', 'dim_product_item') }}
)


, fct_availability_rate as (
select a.report_date
     , a.product_id
     , b.product_color_code
     , a.product_color_code as sap_style_id_with_cv_fallback
     , b.product_color
     , cast(a.size_availability_rate as double) as size_availability_rate
     , a.is_reporting_relevant
from {{ source('dat_core', 'fct_availability_rate') }} a
left join
     dim_product_item b
on a.product_id = b.product_id
and a.product_color_code = b.sap_style_id_with_cv_fallback
--
{% if is_incremental() %}
    -- adapt the date period depending on whether the load is incremental or not
    where a.report_date between date( {{ start_date }} ) and date( {{ end_date }} )
{% endif %}
--
)


, base as (
select distinct
       report_date
     , product_id
     , product_color_code
     , product_color_code as product_color_code_legacy
     , product_color
     , size_availability_rate
     , false as is_sap_color
     , is_reporting_relevant
from fct_availability_rate

union distinct

select distinct
       report_date
     , product_id
     , sap_style_id_with_cv_fallback as product_color_code
     , product_color_code as product_color_code_legacy
     , product_color
     , size_availability_rate
     , true as is_sap_color
     , is_reporting_relevant
from fct_availability_rate
where length(sap_style_id_with_cv_fallback) > 2 -- sap colours only
)


-- normalise the data per day, id and color_code
-- this is needed as there are some mismatches between product_color_code and sap_stype_id_with_cv_fallback in the original dim_product_item table
-- for an example, check product_id = '32627750' and product_color_code = '20' 
select 'starburst' as data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , report_date
     , product_id
     , product_color_code
     , product_color_code_legacy
     , product_color
     , min(size_availability_rate) as size_availability_rate
     , max(is_sap_color) as is_sap_color
     , max(is_reporting_relevant) as is_reporting_relevant
from base
group by 3,4,5,6,7
