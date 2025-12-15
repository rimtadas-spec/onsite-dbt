{{
    config(
      materialized='incremental',
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level2"],
    )
}}


-- setup date variables
{% set start_date = var("start_dt_2") %}
{% set end_date   = var("end_dt_1") %}


select data_source_
     , cast(current_timestamp(6) at time zone 'UTC' as timestamp(6)) as modified_at_timestamp_utc
     , event_date
	   , event_timestamp_local
	   , event_timestamp_utc
     , event_name
     , session_id
     , session_id_adj
     , user_id
     , registration_id
     , invitation_campaign as registration_invitation_campaign
     , case when split_part(regexp_extract(page_full, '(?i)[&?]site_source_name=([^&]+)'), '=', 2) in ('ig','fb') 
                then split_part(regexp_extract(page_full, '(?i)[&?]site_source_name=([^&]+)'), '=', 2)
            else 'other'
       end as registration_meta_platform
from {{ ref('ga_events') }}
where event_date between date( {{ start_date }} ) and date( {{ end_date }} )
and event_name = 'successful_user_registration'
