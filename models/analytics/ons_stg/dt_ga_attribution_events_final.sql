{{
    config(
      unique_key='event_date',
      properties={"partitioning": "ARRAY['event_date']"},
      tags=["starburst","level5","once","many"],
    )
}}


-- Get excluded journeys
-- This table is relevant starting q3 2024
with excluded_journeys as (
select array_join( array_agg( lower(campaign_id) order by campaign_id), '|') as excluded_journeys_list
from {{ source('dmd_mrt_marketing', 'dim_journeys') }}
)


-- Here we set flags if a session is direct (is_direct) or direct including exclusion campaigns (is_direct_or_exclusion_source)
-- Thereafter, we create a column with the event_timestamps for the non-direct sources. (this will be needed in the next step). 
-- If the session is direct, this field will give null 
, attr1 as (
select *
     , case when not is_direct then event_timestamp_utc end as event_timestamp_utc_nondirect
     , case when not is_direct_or_exclusion_source then event_timestamp_utc end as event_timestamp_utc_nondirect_or_exclusion 
from (
      select coalesce(user_id, user_id_sessiondim) as user_id
           , event_date
           , session_id
           , application_environment
           , event_timestamp_utc
           , event_name
           , event_traffic_source
           , event_traffic_campaign
           , event_traffic_medium
           , count_addtocarts
           , count_addtowishlists
           , count_productclicks
           , session_landing_page
           -- identify direct sessions
           , (event_traffic_source ='(direct)' and event_traffic_medium = '(not set)' ) or 
             event_traffic_medium = '(none)'                                            or 
             event_name = 'direct' 
             as is_direct
           -- identify sessions originating from excluded journeys
           , case when event_date < date('2024-07-01') then regexp_like(event_traffic_campaign, 'bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') -- old exclusion list (until q2 2024)
                  else regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) -- new exclusion list (from q3 2024)
             end as is_exclusion_source
           -- identify direct sessions or sessions originating from excluded journeys
           , (event_traffic_source ='(direct)' and event_traffic_medium = '(not set)' ) or 
             event_traffic_medium = '(none)'                                            or 
             event_name = 'direct'                                                      or 
             (case when event_date < date('2024-07-01') then regexp_like(event_traffic_campaign, 'bj25|bj32|bj33|bj38|bj39|bj43|bt01|bj01|bj02|bt11|bt12') -- old exclusion list (until q2 2024)
                   else regexp_like(event_traffic_campaign, (select excluded_journeys_list from excluded_journeys) ) -- new exclusion list (from q3 2024)
              end)
             as is_direct_or_exclusion_source     
      from {{ ref('dt_ga_attribution_events_cleaned') }}
      where
      -- adapt the date period depending on whether the load is incremental or not
      -- we need 7 days before the min date, as 7 days is the back attribution window
      {% if is_incremental() %}
            event_date between date_add('day', -7, {{var("start_dt_2")}} ) and {{var("end_dt_1")}}
      {% else %}
            event_date between date_add('day', -7, date('2024-09-23') ) and {{var("end_dt_1")}}
      {% endif %}
      --
     )
)


-- In this step we look back for the previous nun-null value in the created event_timestamp column  
, attr2 as (
select *
     , case when is_direct then max(previous_nondirect_timestamp_utc_helper) over (partition by user_id order by event_timestamp_utc rows between unbounded preceding and current row) end as previous_nondirect_timestamp_utc
     , case when is_direct then max(previous_nondirect_or_excl_timestamp_utc_helper) over (partition by user_id order by event_timestamp_utc rows between unbounded preceding and current row) end as previous_nondirect_or_excl_timestamp_utc
     , date_diff(
            'day'
          , (case when is_direct then max(previous_nondirect_timestamp_utc_helper) over (partition by user_id order by event_timestamp_utc rows between unbounded preceding and current row) end)
          , event_timestamp_utc
       ) as days_since_previous_nondirect
     , date_diff(
            'day'
          , (case when is_direct then max(previous_nondirect_or_excl_timestamp_utc_helper) over (partition by user_id order by event_timestamp_utc rows between unbounded preceding and current row) end)
          , event_timestamp_utc
       ) as days_since_previous_nondirect_or_excl
from( 
     select *
            -- here we do the lookback for the non-null value 
            -- because trino sql doesn't support ignore nulls, we will first create a helper column and then max it in the next step
          , case when is_direct then last_value(event_timestamp_utc_nondirect) over (partition by user_id order by event_timestamp_utc rows between unbounded preceding and 1 preceding) end as previous_nondirect_timestamp_utc_helper
          , case when is_direct then last_value(event_timestamp_utc_nondirect_or_exclusion) over (partition by user_id order by event_timestamp_utc rows between unbounded preceding and 1 preceding) end as previous_nondirect_or_excl_timestamp_utc_helper
     from attr1
    )
)


-- Now we do a selfjoin, join on the last previous nondirect event timestamp 
, attr3 as (
select a.*
     , b.event_traffic_source as event_traffic_source_attributed
     , b.event_traffic_campaign as event_traffic_campaign_attributed
     , b.event_traffic_medium as event_traffic_medium_attributed
     , c.event_traffic_source as event_traffic_source_attributed_w_excl
     , c.event_traffic_campaign as event_traffic_campaign_attributed_w_excl
     , c.event_traffic_medium as event_traffic_medium_attributed_w_excl
from attr2 a 
left join attr2 b on a.user_id = b.user_id and a.previous_nondirect_timestamp_utc = b.event_timestamp_utc
left join attr2 c on a.user_id = c.user_id and a.previous_nondirect_or_excl_timestamp_utc = c.event_timestamp_utc
)


select user_id
     , event_date
     , session_id
     , application_environment
     , event_timestamp_utc
     , event_name
     , event_traffic_source
     , event_traffic_campaign
     , event_traffic_medium
     , count_addtocarts
     , count_addtowishlists
     , count_productclicks
     , session_landing_page
     , is_direct
     , is_exclusion_source
     , is_direct_or_exclusion_source
     , cast(event_timestamp_utc_nondirect as timestamp(6)) as event_timestamp_utc_nondirect
     , cast(event_timestamp_utc_nondirect_or_exclusion as timestamp(6)) as event_timestamp_utc_nondirect_or_exclusion
     , cast(previous_nondirect_timestamp_utc as timestamp(6)) as previous_nondirect_timestamp_utc
     , cast(previous_nondirect_or_excl_timestamp_utc as timestamp(6)) as previous_nondirect_or_excl_timestamp_utc
     , cast(days_since_previous_nondirect as bigint) as days_since_previous_nondirect
     , cast(days_since_previous_nondirect_or_excl as bigint) as days_since_previous_nondirect_or_excl
     , event_traffic_source_attributed
     , event_traffic_campaign_attributed
     , event_traffic_medium_attributed
     , event_traffic_source_attributed_w_excl
     , event_traffic_campaign_attributed_w_excl
     , event_traffic_medium_attributed_w_excl
     , cast(date_diff('hour', previous_nondirect_timestamp_utc, event_timestamp_utc) as bigint) as hours_since_previous_nondirect
     , cast(date_diff('hour', previous_nondirect_or_excl_timestamp_utc, event_timestamp_utc) as bigint) as hours_since_previous_nondirect_or_excl
from attr3 
where user_id is not null 
and
-- adapt the date period depending on whether the load is incremental or not
{% if is_incremental() %}
    event_date between {{var("start_dt_2")}} and {{var("end_dt_1")}}
{% else %}
    event_date between date('2024-09-23') and {{var("end_dt_1")}}
{% endif %}
--
