{{
    config(
      unique_key='report_date',
      properties={"partitioning": "ARRAY['report_date']"},
      tags=["starburst","level0","once"],
    )
}}


-- set date variables

    -- run date reference - usually today
{% set run_date = modules.datetime.date.today().strftime("'%Y-%m-%d'") %}

    -- start date - taking into account if the table runs for the first time or incrementaly
{% if is_incremental() %}
    {% set start_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
{% else %}
    {% set start_date = "'2024-01-01'" %}
{% endif %}

    -- end date
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}




select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , cast(date_id as integer) as date_id
     , report_date
     , report_date_py
     , report_date_ppy
     , cast(report_year as integer) as report_year
     , cast(report_year_iso as integer) as report_year_iso
     , cast(report_month as integer) as report_month
     , report_month_name
     , report_year_month
     , cast(report_month_number as integer) as report_month_number
     , cast(report_week as integer) as report_week
     , cast(adj_report_week as integer) as adj_report_week
     , cast(report_week_iso as integer) as report_week_iso
     , report_week_name
     , report_week_name_iso
     , report_year_week
     , adj_report_year_week
     , report_year_week_iso
     , cast(report_quarter as integer) as report_quarter
     , report_quarter_name
     , cast(day_number_week as integer) as day_number_week
     , day_name_week
     , cast(day_number_month as integer) as day_number_month
     , cast(day_number_year as integer) as day_number_year
     , is_weekend
     , is_first_day_of_year
     , is_last_day_of_year
     , is_first_day_of_month
     , is_last_day_of_month
     , is_first_day_of_week
     , is_last_day_of_week
     , report_year_week_content_creation
from {{ source('dat_core', 'dim_date') }}
where report_date between date( {{ start_date }} ) and date( {{ end_date }} )