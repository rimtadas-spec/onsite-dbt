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
    -- start and end dates
{% set start_date = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}
{% set end_date   = "date_add('day', " ~ -1 ~ ", date(" ~ run_date ~ ") )" %}


select cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
, *
from {{ source('dat_core', 'dim_date') }}
where report_date between date( {{ start_date }} ) and date( {{ end_date }} )