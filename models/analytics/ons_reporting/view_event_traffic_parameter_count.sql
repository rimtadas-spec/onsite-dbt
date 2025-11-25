{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level6","once"],
    )
}}


-- setup date variables
{% if is_incremental() %}
    {% set start_date = "date_add('day', " ~ -7 ~ ", date(" ~ var("start_dt_2") ~ ") )" %}
{% else %}
    {% set start_date = "'2024-10-13'" %}
{% endif %}

{% set end_date = var("end_dt_1") %}



select 
 max(cast(current_timestamp(6) at time zone 'UTC' as timestamp(6))) as modified_at_timestamp_utc
, a.event_date
, a.application_environment 
, b.application_country
, a.event_traffic_source 
, a.event_traffic_medium
, regexp_replace(a.event_traffic_campaign ,'%(25)*3a', ':') as event_traffic_campaign 
, count(*) as visit_events
, sum(case when b.user_id is not null then 1 else 0 end) as visits_loggedin_events
from  {{ ref('dt_ga_attribution_events_cleaned') }} a--iceberg.ons_analytics_stg.dt_ga_attribution_events_cleaned
left join
{{ ref('dim_ga_sessions') }} b --iceberg.ons_analytics_stg.dim_ga_sessions
on a.event_date = b.event_date
and a.session_id = b.session_id
and a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and b.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
--
where a.event_date between date( {{ start_date }} ) and date( {{ end_date }} )
group by 2,3,4,5,6,7